package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

const (
	Active    = "active"
	Completed = "completed"
)

const (
	OriginAPI    = "api"
	OriginConfig = "config"
)

// Watch is a polled subject. Spec is opaque watch spec JSON; the store never
// parses it. Changing Subject or ResetKey on a config watch resets it.
type Watch struct {
	ID         string
	Subject    string
	ResetKey   string
	Spec       json.RawMessage
	Origin     string
	Status     string
	Interval   time.Duration
	NextPollAt time.Time
	LastPollAt time.Time
	LastError  string
	CreatedAt  time.Time
}

const watchColumns = `id, subject, reset_key, spec, origin, status, interval_ms, next_poll_at, last_poll_at, last_error, created_at`

func scanWatch(row interface{ Scan(...any) error }) (Watch, error) {
	var w Watch
	var spec string
	var interval, next, last, created int64
	err := row.Scan(&w.ID, &w.Subject, &w.ResetKey, &spec, &w.Origin, &w.Status, &interval, &next, &last, &w.LastError, &created)
	w.Spec = json.RawMessage(spec)
	w.Interval = time.Duration(interval) * time.Millisecond
	w.NextPollAt, w.LastPollAt, w.CreatedAt = fromMS(next), fromMS(last), fromMS(created)
	return w, err
}

// InsertWatch adds an active watch. It reports false, and changes nothing,
// when the ID is taken.
func (s *Store) InsertWatch(ctx context.Context, w Watch) (bool, error) {
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO watches (id, subject, reset_key, spec, origin, status, interval_ms, next_poll_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO NOTHING`,
		w.ID, w.Subject, w.ResetKey, string(w.Spec), w.Origin, Active, w.Interval.Milliseconds(), ms(w.NextPollAt), ms(w.CreatedAt))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// Reconcile makes the database match the config in one transaction. The route
// table holds exactly routes, keeping the counters of routes that stay. The
// config watches are exactly watches: a new one is due at now, a kept one
// keeps its status and snapshot, and one whose subject or reset key changed
// starts over. The subject names the kind, but can hide part of the target,
// such as an http.json URL's query.
func (s *Store) Reconcile(ctx context.Context, routes []string, watches []Watch, now time.Time) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		keep, err := json.Marshal(append([]string{}, routes...))
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM webhook_routes WHERE name NOT IN (SELECT value FROM json_each(?))`, string(keep)); err != nil {
			return err
		}
		for _, name := range routes {
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO webhook_routes (name) VALUES (?)`, name); err != nil {
				return err
			}
		}

		ids := make([]string, len(watches))
		for i, w := range watches {
			ids[i] = w.ID
			if err := reconcileWatch(ctx, tx, w, now); err != nil {
				return err
			}
		}
		if keep, err = json.Marshal(ids); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `SELECT id FROM watches WHERE origin = ? AND id NOT IN (SELECT value FROM json_each(?))`, OriginConfig, string(keep))
		if err != nil {
			return err
		}
		var gone []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			gone = append(gone, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, id := range gone {
			if err := deleteWatch(ctx, tx, id); err != nil {
				return err
			}
		}
		return nil
	})
}

func reconcileWatch(ctx context.Context, tx *sql.Tx, w Watch, now time.Time) error {
	var subject, resetKey, origin string
	err := tx.QueryRowContext(ctx, `SELECT subject, reset_key, origin FROM watches WHERE id = ?`, w.ID).Scan(&subject, &resetKey, &origin)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_, err = tx.ExecContext(ctx, `
			INSERT INTO watches (id, subject, reset_key, spec, origin, status, interval_ms, next_poll_at, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			w.ID, w.Subject, w.ResetKey, string(w.Spec), OriginConfig, Active, w.Interval.Milliseconds(), ms(now), ms(now))
		return err
	case err != nil:
		return err
	case origin != OriginConfig:
		return fmt.Errorf("watch %s: the id belongs to a watch added through the API", w.ID)
	case subject == w.Subject && resetKey == w.ResetKey:
		_, err = tx.ExecContext(ctx, `UPDATE watches SET spec = ?, interval_ms = ? WHERE id = ?`,
			string(w.Spec), w.Interval.Milliseconds(), w.ID)
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE watches SET subject = ?, reset_key = ?, spec = ?, interval_ms = ?, status = ?, next_poll_at = ?, last_poll_at = 0, last_error = ''
		WHERE id = ?`,
		w.Subject, w.ResetKey, string(w.Spec), w.Interval.Milliseconds(), Active, ms(now), w.ID); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM snapshots WHERE stream = ?`, WatchStream(w.ID))
	return err
}

func (s *Store) Watch(ctx context.Context, id string) (Watch, error) {
	w, err := scanWatch(s.db.QueryRowContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

// Watches lists every watch, oldest first.
func (s *Store) Watches(ctx context.Context) ([]Watch, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+watchColumns+` FROM watches ORDER BY created_at, id`)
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
	return s.tx(ctx, func(tx *sql.Tx) error { return deleteWatch(ctx, tx, id) })
}

func deleteWatch(ctx context.Context, tx *sql.Tx, id string) error {
	res, err := tx.ExecContext(ctx, `DELETE FROM watches WHERE id = ?`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM snapshots WHERE stream = ?`, WatchStream(id))
	return err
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
		if err := rows.Err(); err != nil {
			return err
		}
		for _, w := range due {
			if _, err := tx.ExecContext(ctx, `UPDATE watches SET next_poll_at = ? WHERE id = ?`, ms(now.Add(w.Interval)), w.ID); err != nil {
				return err
			}
		}
		return nil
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

// RecordPoll stores a failed poll, which started at started. Like a
// successful one, it leaves the next poll where it is, but not before after.
func (s *Store) RecordPoll(ctx context.Context, id string, started, after time.Time, errMsg string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE watches SET last_poll_at = ?, next_poll_at = MAX(next_poll_at, ?), last_error = ? WHERE id = ?`,
		ms(started), ms(after), truncate(errMsg), id)
	return err
}

func WatchStream(id string) string { return streamKey("watch", id) }

func RouteStream(route, subject string) string { return streamKey("route", route, subject) }

// streamKey is a JSON array, so no route or subject can alias another.
func streamKey(parts ...string) string {
	b, _ := transition.Canonical(parts)
	return string(b)
}

func truncate(s string) string {
	const max = 2000
	s = strings.ToValidUTF8(s, "?")
	if len(s) <= max {
		return s
	}
	return strings.ToValidUTF8(s[:max], "") + "..."
}
