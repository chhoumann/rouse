// Package store persists rouse state in SQLite (pure Go, WAL mode). Every
// state change that can wake someone commits in one transaction: dedupe
// record, snapshot, audit event, and outbox rows.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

var ErrNotFound = errors.New("not found")

// Store is a handle on the rouse database. It is safe for concurrent use.
type Store struct {
	db *sql.DB
}

// Open opens or creates the database at path and migrates it.
//
// busy_timeout bounds how long a writer waits for the lock. _txlock=immediate
// takes the write lock at BEGIN, so concurrent writers queue on busy_timeout
// instead of failing to upgrade.
func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db}
	if err := s.migrate(context.Background()); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate %s: %w", path, err)
	}
	return s, nil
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

func (s *Store) tx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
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
