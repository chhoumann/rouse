// Package store persists rouse state in SQLite (pure Go, WAL mode). Every
// state change that can wake someone commits in one transaction: dedupe
// record, snapshot, audit event, and outbox rows.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var ErrNotFound = errors.New("not found")

// Store is a handle on the rouse database. It is safe for concurrent use.
type Store struct {
	db    *sql.DB
	stmts statements
	// writeSem serializes in-process writers in Go's FIFO channel wait queue so
	// concurrent writes (Apply, Claim, PruneHistory) do not starve each other:
	// SQLite's own wait for a lock is not fair. WAL readers do not acquire it.
	writeSem chan struct{}
	nowMu    sync.RWMutex
	nowFn    func() time.Time
	// Unfold rebuilds the update of a delivery folded on route at the given
	// time. Set it before a store with fold routes is used.
	Unfold func(route, subject string, obs transition.Observation, at time.Time) Update
}

// busyRound is SQLite's busy_timeout: how long one try waits for a lock that
// another process holds, since rouse's own writers queue on writeSem. It is not
// how long a write waits: retryBusy tries again until its context ends, which a
// wait inside SQLite does not notice. SQLite sleeps for 1 to 100 ms between its
// looks at the lock, 228 ms in all before it settles at 100 ms, so a round gives
// a short lock every chance to clear.
const busyRound = 250 * time.Millisecond

var sqliteDSNQuery = fmt.Sprintf("_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_txlock=immediate", busyRound.Milliseconds())

func sqliteDSN(path string) string {
	if path == ":memory:" {
		return ":memory:?" + sqliteDSNQuery
	}
	u := &url.URL{
		Scheme:   "file",
		OmitHost: true,
		Path:     path,
		RawQuery: sqliteDSNQuery,
	}
	return u.String()
}

// RealPath resolves the symlinks in path, also a last one that points at a
// database not created yet, so every path to one database names the same
// file before the database exists.
func RealPath(path string) (string, error) {
	seen := map[string]bool{}
	for {
		dir, err := filepath.EvalSymlinks(filepath.Dir(path))
		if err != nil {
			return "", err
		}
		path = filepath.Join(dir, filepath.Base(path))
		info, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) || err == nil && info.Mode()&fs.ModeSymlink == 0 {
			return path, nil
		}
		if err != nil {
			return "", err
		}
		if seen[path] {
			return "", fmt.Errorf("%s: symlink loop", path)
		}
		seen[path] = true
		link, err := os.Readlink(path)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(link) {
			link = filepath.Join(dir, link)
		}
		path = link
	}
}

// makePrivate leaves the database at path, created if missing, readable only by
// its owner: it holds the headers of API watches and what private repositories
// report. path must be real, since SQLite keeps the -wal and -shm files next to
// the database and not next to a symlink to it. SQLite gives new ones the
// database's mode, and a crash can leave old ones behind. An existing file is
// never opened here, since closing it would drop the locks SQLite holds on it
// in this process.
func makePrivate(path string) error {
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		f.Close()
	}
	for _, name := range []string{path, path + "-wal", path + "-shm"} {
		if err := os.Chmod(name, 0o600); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// Open opens or creates the database at path and migrates it.
//
// _txlock=immediate takes the write lock at BEGIN, the one place a transaction
// can find it taken, instead of failing to upgrade later. While another process
// holds the lock, Open waits and logs that it does.
func Open(path string) (*Store, error) {
	if path != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return nil, err
		}
		var err error
		if path, err = RealPath(path); err != nil {
			return nil, err
		}
		if err := makePrivate(path); err != nil {
			return nil, err
		}
	}
	db, err := sql.Open("sqlite", sqliteDSN(path))
	if err != nil {
		return nil, err
	}
	if path == ":memory:" {
		// Each connection to ":memory:" opens a separate private database; cap
		// the pool to one connection so concurrent callers share the migrated DB.
		db.SetMaxOpenConns(1)
	}
	s := &Store{db: db, writeSem: make(chan struct{}, 1)}
	if err := s.migrate(context.Background()); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate %s: %w", path, err)
	}
	if err := s.prepare(context.Background()); err != nil {
		db.Close()
		return nil, fmt.Errorf("prepare %s: %w", path, err)
	}
	return s, nil
}

// statements are the ones every poll, webhook delivery and wake runs. Compiling
// them costs more than running them, so they are prepared once per connection.
// SQLite recompiles them itself when the schema or its statistics change.
type statements struct {
	cursor, watchState, finishPoll                 *sql.Stmt
	lastFold, dropFolds                            *sql.Stmt
	foldTrace, dropFoldTrace                       *sql.Stmt
	insertDelivery, countDelivery                  *sql.Stmt
	snapshot, putSnapshot, touchSnapshot           *sql.Stmt
	insertEvent, insertOutbox                      *sql.Stmt
	claimHead, claimRow, claimStream               *sql.Stmt
	claimedRow, claimedStream, delivered, nextHead *sql.Stmt
}

func (s *Store) prepare(ctx context.Context) error {
	for _, p := range []struct {
		stmt  **sql.Stmt
		query string
	}{
		{&s.stmts.cursor, `SELECT cursor FROM snapshots WHERE stream = ?`},
		{&s.stmts.watchState, `SELECT status, expires_at FROM watches WHERE id = ?`},
		{&s.stmts.finishPoll, `UPDATE watches SET last_poll_at = ?, last_error = '', consecutive_failures = 0, error_woken = 0, failing_since = 0, hold_until = 0 WHERE id = ? RETURNING status`},
		{&s.stmts.lastFold, `SELECT COALESCE(MAX(id), 0) FROM folds`},
		{&s.stmts.dropFolds, `DELETE FROM folds WHERE id <= ? AND EXISTS (SELECT 1 FROM fold_watches WHERE fold_id = folds.id AND watch_id = ?)`},
		{&s.stmts.foldTrace, `SELECT fold_id, trace_id, parent_span_id, trace_flags FROM fold_traces WHERE watch_id = ?`},
		{&s.stmts.dropFoldTrace, `DELETE FROM fold_traces WHERE watch_id = ? AND fold_id <= ?`},
		{&s.stmts.insertDelivery, `INSERT INTO seen_deliveries (route, delivery_id, seen_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING`},
		{&s.stmts.countDelivery, `UPDATE webhook_routes SET deliveries = deliveries + 1, last_delivery_at = ? WHERE name = ?`},
		{&s.stmts.snapshot, `SELECT state, cursor FROM snapshots WHERE stream = ?`},
		{&s.stmts.putSnapshot, `
			INSERT INTO snapshots (stream, subject, state, cursor, updated_at) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(stream) DO UPDATE SET state = excluded.state, cursor = excluded.cursor, updated_at = excluded.updated_at`},
		{&s.stmts.touchSnapshot, `UPDATE snapshots SET updated_at = MAX(updated_at, ?) WHERE stream = ?`},
		{&s.stmts.insertEvent, `
			INSERT INTO events (stream, subject, watch_id, watch_ref, route, kind, summary, transition, created_at, trace_id, parent_span_id, trace_flags, watch_origin)
			VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, COALESCE((SELECT origin FROM watches WHERE id = ?3), ''))`},
		{&s.stmts.insertOutbox, `
			INSERT INTO outbox (event_id, stream, target, args, webhook, status, next_attempt_at, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`},
		{&s.stmts.claimHead, claimQuery},
		{&s.stmts.claimRow, `UPDATE outbox SET status = ?, attempts = attempts + 1 WHERE id = ? AND status = ?`},
		{&s.stmts.claimStream, `UPDATE outbox INDEXED BY outbox_active_group
			SET status = ?1, attempts = attempts + 1
			WHERE stream = ?2 AND target = ?3 AND ` + activeOutbox + ` AND status = '` + Pending + `'
			  AND id < COALESCE((SELECT d.id FROM outbox d INDEXED BY outbox_active_group
			                     WHERE d.stream = ?2 AND d.target = ?3 AND d.` + activeOutbox + ` AND d.status = '` + Pending + `'
			                       AND d.next_attempt_at > ?4 ORDER BY d.id LIMIT 1), 9223372036854775807)`},
		{&s.stmts.claimedRow, `SELECT ` + outboxColumns + ` FROM outbox o JOIN events e ON e.id = o.event_id WHERE o.id = ? AND o.status = ?`},
		{&s.stmts.claimedStream, `SELECT ` + outboxColumns + ` FROM outbox o INDEXED BY outbox_active_group JOIN events e ON e.id = o.event_id
			WHERE o.stream = ? AND o.target = ? AND o.` + activeOutbox + ` AND o.status = '` + Delivering + `' ORDER BY o.id`},
		{&s.stmts.delivered, `UPDATE outbox INDEXED BY outbox_active_group
			SET status = ?, delivered_at = ?, last_error = ''
			WHERE stream = ? AND target = ? AND ` + activeOutbox + ` AND status = '` + Delivering + `'`},
		{&s.stmts.nextHead, nextAttemptQuery},
	} {
		var err error
		if *p.stmt, err = s.db.PrepareContext(ctx, p.query); err != nil {
			return err
		}
	}
	return nil
}

// SetNow configures the clock sampled inside serialized write transactions
// after BeginTx. Passing nil restores the default time.Now().UTC() clock.
func (s *Store) SetNow(fn func() time.Time) {
	s.nowMu.Lock()
	s.nowFn = fn
	s.nowMu.Unlock()
}

func (s *Store) now() time.Time {
	s.nowMu.RLock()
	fn := s.nowFn
	s.nowMu.RUnlock()
	if fn != nil {
		return fn().UTC()
	}
	return time.Now().UTC()
}

func (s *Store) Close() error { return s.db.Close() }

var migrations = []string{`
CREATE TABLE watches (
	id           TEXT PRIMARY KEY,
	subject      TEXT NOT NULL,
	spec         TEXT NOT NULL,
	origin       TEXT NOT NULL,
	status       TEXT NOT NULL,
	interval_ms  INTEGER NOT NULL,
	next_poll_at INTEGER NOT NULL,
	last_poll_at INTEGER NOT NULL DEFAULT 0,
	last_error   TEXT NOT NULL DEFAULT '',
	created_at   INTEGER NOT NULL
);
CREATE INDEX watches_due ON watches(status, next_poll_at);
CREATE INDEX watches_subject ON watches(subject);

CREATE TABLE snapshots (
	stream     TEXT PRIMARY KEY,
	subject    TEXT NOT NULL,
	state      TEXT NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE TABLE webhook_routes (
	name             TEXT PRIMARY KEY,
	deliveries       INTEGER NOT NULL DEFAULT 0,
	duplicates       INTEGER NOT NULL DEFAULT 0,
	last_delivery_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE seen_deliveries (
	route       TEXT NOT NULL,
	delivery_id TEXT NOT NULL,
	seen_at     INTEGER NOT NULL,
	PRIMARY KEY (route, delivery_id)
);
CREATE INDEX seen_deliveries_age ON seen_deliveries(seen_at);

CREATE TABLE events (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	stream     TEXT NOT NULL,
	subject    TEXT NOT NULL,
	watch_id   TEXT NOT NULL DEFAULT '',
	route      TEXT NOT NULL DEFAULT '',
	kind       TEXT NOT NULL,
	summary    TEXT NOT NULL,
	transition TEXT NOT NULL,
	created_at INTEGER NOT NULL
);
CREATE INDEX events_subject ON events(subject, id);

CREATE TABLE outbox (
	id              INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id        INTEGER NOT NULL REFERENCES events(id),
	stream          TEXT NOT NULL,
	target          TEXT NOT NULL,
	args            TEXT NOT NULL DEFAULT '{}',
	status          TEXT NOT NULL,
	attempts        INTEGER NOT NULL DEFAULT 0,
	next_attempt_at INTEGER NOT NULL,
	lease_until     INTEGER NOT NULL DEFAULT 0,
	lease_token     TEXT NOT NULL DEFAULT '',
	last_error      TEXT NOT NULL DEFAULT '',
	created_at      INTEGER NOT NULL,
	delivered_at    INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX outbox_due ON outbox(status, next_attempt_at);
CREATE INDEX outbox_group ON outbox(stream, target, id);
CREATE INDEX outbox_lease ON outbox(lease_token) WHERE lease_token != '';
`, `
DROP INDEX IF EXISTS outbox_lease;
DROP INDEX IF EXISTS outbox_due;
DROP INDEX IF EXISTS outbox_group;
ALTER TABLE outbox DROP COLUMN lease_until;
ALTER TABLE outbox DROP COLUMN lease_token;
CREATE INDEX outbox_due ON outbox(status, target, next_attempt_at);
CREATE INDEX outbox_group ON outbox(stream, target, status, id);
`, `
ALTER TABLE snapshots ADD COLUMN cursor TEXT NOT NULL DEFAULT '{}';
ALTER TABLE watches ADD COLUMN reset_key TEXT NOT NULL DEFAULT '';
UPDATE watches SET reset_key = COALESCE(json_extract(spec, '$.ref'), '') WHERE reset_key = '';
`, `
ALTER TABLE watches ADD COLUMN consecutive_failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE watches ADD COLUMN error_woken INTEGER NOT NULL DEFAULT 0;
`, `
DROP INDEX IF EXISTS outbox_due;
DROP INDEX IF EXISTS outbox_group;
CREATE INDEX outbox_active_due ON outbox(target, next_attempt_at, id) WHERE status = 'pending';
CREATE INDEX outbox_active_group ON outbox(stream, target, status, id) WHERE status IN ('pending', 'delivering');
CREATE INDEX outbox_event ON outbox(event_id);
CREATE INDEX outbox_status ON outbox(status, id);
`, `
ALTER TABLE watches ADD COLUMN ref TEXT NOT NULL DEFAULT '';
ALTER TABLE watches ADD COLUMN expires_at INTEGER NOT NULL DEFAULT 0;
CREATE INDEX watches_ref ON watches(ref) WHERE ref != '';
CREATE INDEX watches_expires ON watches(expires_at, id) WHERE status = 'active' AND expires_at > 0;
ALTER TABLE events ADD COLUMN watch_ref TEXT NOT NULL DEFAULT '';
ALTER TABLE outbox ADD COLUMN webhook TEXT NOT NULL DEFAULT '';
`, `
ALTER TABLE events ADD COLUMN watch_origin TEXT NOT NULL DEFAULT '';
UPDATE events SET watch_origin = COALESCE((SELECT origin FROM watches WHERE id = watch_id), '') WHERE watch_id != '';
`, `
ALTER TABLE watches ADD COLUMN hold_until INTEGER NOT NULL DEFAULT 0;
-- A rate limit or backoff so far showed only in next_poll_at. A successful poll
-- clears last_error and error_woken, so these watches have not had one since.
-- Expired ones count too, since a config watch can be given more time.
UPDATE watches SET hold_until = next_poll_at
WHERE error_woken != 0 OR last_error LIKE '%rate limited%';
-- Deliveries waiting for a watch to report them. AUTOINCREMENT because a poll
-- remembers the last id it covers, so ids must never come back.
CREATE TABLE folds (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	route       TEXT NOT NULL,
	subject     TEXT NOT NULL,
	observation TEXT NOT NULL,
	folded_at   INTEGER NOT NULL
);
-- The watches each delivery nudged. Only they can report it: one added later
-- starts from the changed state.
CREATE TABLE fold_watches (
	fold_id  INTEGER NOT NULL REFERENCES folds(id) ON DELETE CASCADE,
	watch_id TEXT NOT NULL,
	PRIMARY KEY (fold_id, watch_id)
) WITHOUT ROWID;
`, `
-- The W3C trace that made each event, which its outbox rows share, and the span
-- they are children of. Rows from before this have none.
ALTER TABLE events ADD COLUMN trace_id TEXT NOT NULL DEFAULT '';
ALTER TABLE events ADD COLUMN parent_span_id TEXT NOT NULL DEFAULT '';
ALTER TABLE events ADD COLUMN trace_flags TEXT NOT NULL DEFAULT '';
ALTER TABLE folds ADD COLUMN trace_id TEXT NOT NULL DEFAULT '';
ALTER TABLE folds ADD COLUMN parent_span_id TEXT NOT NULL DEFAULT '';
ALTER TABLE folds ADD COLUMN trace_flags TEXT NOT NULL DEFAULT '';
-- The newest delivery that nudged each watch, until the watch has polled for it.
-- The first watch to poll drops the fold itself, but each one that it nudged may
-- report the change behind it.
CREATE TABLE fold_traces (
	watch_id       TEXT PRIMARY KEY,
	fold_id        INTEGER NOT NULL,
	trace_id       TEXT NOT NULL,
	parent_span_id TEXT NOT NULL,
	trace_flags    TEXT NOT NULL
) WITHOUT ROWID;
`, `
-- When the first of a watch's failed polls in a row began, or 0. For an outage
-- already under way, the newest failure is the only one on record.
ALTER TABLE watches ADD COLUMN failing_since INTEGER NOT NULL DEFAULT 0;
UPDATE watches SET failing_since = last_poll_at WHERE consecutive_failures > 0;
`}

func (s *Store) migrate(ctx context.Context) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		var version int
		if err := tx.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
			return err
		}
		if version > len(migrations) {
			return fmt.Errorf("database schema version %d is newer than supported version %d", version, len(migrations))
		}
		if version == len(migrations) {
			return nil
		}
		for i := version; i < len(migrations); i++ {
			if _, err := tx.ExecContext(ctx, migrations[i]); err != nil {
				return fmt.Errorf("migration %d: %w", i+1, err)
			}
		}
		_, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, len(migrations)))
		return err
	})
}

func (s *Store) lockWrite(ctx context.Context) (func(), error) {
	select {
	case s.writeSem <- struct{}{}:
		return func() { <-s.writeSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Store) execWrite(ctx context.Context, query string, args ...any) (sql.Result, error) {
	unlock, err := s.lockWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	var res sql.Result
	err = retryBusy(ctx, func() error {
		res, err = s.db.ExecContext(ctx, query, args...)
		return err
	})
	return res, err
}

// settle runs a write that must not be cut short, such as the outcome of a
// delivery already made. Once ctx ends it only gives up its wait for a lock that
// another process holds.
func (s *Store) settle(ctx context.Context, exec func(context.Context) error) error {
	write := context.WithoutCancel(ctx)
	unlock, err := s.lockWrite(write)
	if err != nil {
		return err
	}
	defer unlock()
	return retryBusy(ctx, func() error { return exec(write) })
}

// retryBusy runs fn until it finds the database unlocked or ctx ends.
func retryBusy(ctx context.Context, fn func() error) error {
	for warned := false; ; warned = true {
		err := fn()
		busy, ok := errors.AsType[*sqlite.Error](err)
		if !ok || busy.Code()&0xff != sqlite3.SQLITE_BUSY || ctx.Err() != nil {
			return err
		}
		if !warned {
			slog.Warn("waiting for another process to unlock the database", "err", err)
		}
	}
}

func (s *Store) tx(ctx context.Context, fn func(*sql.Tx) error) error {
	unlock, err := s.lockWrite(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	var tx *sql.Tx
	err = retryBusy(ctx, func() error {
		tx, err = s.db.BeginTx(ctx, nil)
		return err
	})
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

func ms(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func fromMS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v).UTC()
}
