package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
)

// Watch statuses.
const (
	Active    = "active"
	Completed = "completed"
)

// Watch origins: registered through the API, or declared in the config file.
const (
	OriginAPI    = "api"
	OriginConfig = "config"
)

// Watch is a polled subject. Spec is opaque to the store.
type Watch struct {
	ID         string
	Subject    string
	Spec       json.RawMessage
	Origin     string
	Status     string
	Interval   time.Duration
	NextPollAt time.Time
	LastPollAt time.Time
	LastError  string
	CreatedAt  time.Time
}

const watchColumns = `id, subject, spec, origin, status, interval_ms, next_poll_at, last_poll_at, last_error, created_at`

func scanWatch(row interface{ Scan(...any) error }) (Watch, error) {
	var w Watch
	var spec string
	var interval, next, last, created int64
	err := row.Scan(&w.ID, &w.Subject, &spec, &w.Origin, &w.Status, &interval, &next, &last, &w.LastError, &created)
	w.Spec = json.RawMessage(spec)
	w.Interval = time.Duration(interval) * time.Millisecond
	w.NextPollAt, w.LastPollAt, w.CreatedAt = fromMS(next), fromMS(last), fromMS(created)
	return w, err
}

// PutWatch inserts a watch, or updates the subject, spec and interval of an
// existing one with the same ID, keeping its status and snapshot.
func (s *Store) PutWatch(ctx context.Context, w Watch) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO watches (id, subject, spec, origin, status, interval_ms, next_poll_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET subject = excluded.subject, spec = excluded.spec,
			origin = excluded.origin, interval_ms = excluded.interval_ms`,
		w.ID, w.Subject, string(w.Spec), w.Origin, Active, w.Interval.Milliseconds(), ms(w.NextPollAt), ms(w.CreatedAt))
	return err
}

// Watch returns one watch.
func (s *Store) Watch(ctx context.Context, id string) (Watch, error) {
	w, err := scanWatch(s.db.QueryRowContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

// Watches lists every watch, oldest first.
func (s *Store) Watches(ctx context.Context) ([]Watch, error) {
	return s.queryWatches(ctx, `SELECT `+watchColumns+` FROM watches ORDER BY created_at, id`)
}

func (s *Store) queryWatches(ctx context.Context, query string, args ...any) ([]Watch, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Watch
	for rows.Next() {
		w, err := scanWatch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// DeleteWatch removes a watch and its snapshot. Wakes already queued for it
// still deliver.
func (s *Store) DeleteWatch(ctx context.Context, id string) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM watches WHERE id = ?`, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM snapshots WHERE stream = ?`, WatchStream(id))
		return err
	})
}

// PruneConfigWatches deletes config-declared watches whose IDs are not in keep.
func (s *Store) PruneConfigWatches(ctx context.Context, keep []string) error {
	current, err := s.queryWatches(ctx, `SELECT `+watchColumns+` FROM watches WHERE origin = ?`, OriginConfig)
	if err != nil {
		return err
	}
	for _, w := range current {
		if !slices.Contains(keep, w.ID) {
			if err := s.DeleteWatch(ctx, w.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

// ClaimDuePolls returns active watches due at now and pushes each one's next
// poll a full interval out, so a crash mid-poll only delays it.
func (s *Store) ClaimDuePolls(ctx context.Context, now time.Time) ([]Watch, error) {
	var due []Watch
	err := s.tx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE status = ? AND next_poll_at <= ? ORDER BY next_poll_at`, Active, ms(now))
		if err != nil {
			return err
		}
		for rows.Next() {
			w, err := scanWatch(rows)
			if err != nil {
				rows.Close()
				return err
			}
			due = append(due, w)
		}
		rows.Close()
		for _, w := range due {
			if _, err := tx.ExecContext(ctx, `UPDATE watches SET next_poll_at = ? WHERE id = ?`, ms(now.Add(w.Interval)), w.ID); err != nil {
				return err
			}
		}
		return rows.Err()
	})
	return due, err
}

// NextPollAt is when the earliest active watch is due. ok is false when no
// watch is active.
func (s *Store) NextPollAt(ctx context.Context) (at time.Time, ok bool, err error) {
	var v sql.NullInt64
	err = s.db.QueryRowContext(ctx, `SELECT MIN(next_poll_at) FROM watches WHERE status = ?`, Active).Scan(&v)
	return fromMS(v.Int64), v.Valid, err
}

// RecordPoll stores the outcome of a poll that produced no observation: not
// modified, or failed with errMsg.
func (s *Store) RecordPoll(ctx context.Context, id string, now, next time.Time, errMsg string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE watches SET last_poll_at = ?, next_poll_at = ?, last_error = ? WHERE id = ?`,
		ms(now), ms(next), truncate(errMsg), id)
	return err
}

// WatchStream is the snapshot stream key of a watch.
func WatchStream(id string) string { return "watch:" + id }

// RouteStream is the snapshot stream key of a webhook route subject.
func RouteStream(route, subject string) string { return "route:" + route + ":" + subject }

// truncate bounds stored error text; target stderr can be arbitrarily long.
func truncate(s string) string {
	const max = 2000
	s = strings.ToValidUTF8(s, "?")
	if len(s) <= max {
		return s
	}
	return strings.ToValidUTF8(s[:max], "") + "..."
}
