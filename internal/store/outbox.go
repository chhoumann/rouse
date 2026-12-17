package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	Pending    = "pending"
	Delivering = "delivering"
	Delivered  = "delivered"
	Dead       = "dead"
)

type OutboxRow struct {
	ID            int64
	EventID       int64
	Stream        string
	Subject       string
	WatchID       string
	Route         string
	Target        string
	Args          map[string]string
	Status        string
	Attempts      int
	NextAttemptAt time.Time
	LastError     string
	CreatedAt     time.Time
	DeliveredAt   time.Time
	Summary       string
	Transition    json.RawMessage
}

const outboxColumns = `o.id, o.event_id, o.stream, e.subject, e.watch_id, e.route, o.target, o.args, o.status,
	o.attempts, o.next_attempt_at, o.last_error, o.created_at, o.delivered_at, e.summary, e.transition`

func scanOutbox(rows *sql.Rows) (OutboxRow, error) {
	var r OutboxRow
	var args, tr string
	var next, created, delivered int64
	err := rows.Scan(&r.ID, &r.EventID, &r.Stream, &r.Subject, &r.WatchID, &r.Route, &r.Target, &args, &r.Status,
		&r.Attempts, &next, &r.LastError, &created, &delivered, &r.Summary, &tr)
	if err != nil {
		return r, err
	}
	r.NextAttemptAt, r.CreatedAt, r.DeliveredAt = fromMS(next), fromMS(created), fromMS(delivered)
	r.Transition = json.RawMessage(tr)
	return r, json.Unmarshal([]byte(args), &r.Args)
}

func (s *Store) queryOutbox(ctx context.Context, q queryer, where string, args ...any) ([]OutboxRow, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+outboxColumns+` FROM outbox o JOIN events e ON e.id = o.event_id `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OutboxRow
	for rows.Next() {
		r, err := scanOutbox(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// pendingHeads are the oldest pending row of each (stream, target) for a
// target that has no delivery currently in flight. Only a head is ever
// claimed, so each stream delivers to each target in order and at most one
// delivery per (stream, target) is in flight at a time.
const pendingHeads = `SELECT o.id, o.stream, o.next_attempt_at AS due
	FROM outbox o
	WHERE o.target = ?
	  AND o.status = ?
	  AND NOT EXISTS (SELECT 1 FROM outbox p WHERE p.stream = o.stream AND p.target = o.target
	                  AND p.status = ? AND p.id < o.id)
	  AND NOT EXISTS (SELECT 1 FROM outbox a WHERE a.stream = o.stream AND a.target = o.target
	                  AND a.status = ?)`

func pendingHeadsArgs(target string, extra ...any) []any {
	return append([]any{target, Pending, Pending, Delivering}, extra...)
}

// Claim is an in-flight group of outbox rows for one (stream, target), oldest
// first. The last row carries the latest state.
type Claim struct {
	IDs  []int64
	Rows []OutboxRow
}

// Claim claims the head pending row for target that has been due longest. When
// coalesce is true, every pending row of its (stream, target) joins the claim.
// Claim returns nil when nothing is due for target.
func (s *Store) Claim(ctx context.Context, target string, now time.Time, coalesce bool) (*Claim, error) {
	var claim *Claim
	err := s.tx(ctx, func(tx *sql.Tx) error {
		var id int64
		var stream string
		err := tx.QueryRowContext(ctx, `SELECT id, stream FROM (`+pendingHeads+`) WHERE due <= ? ORDER BY due, id LIMIT 1`,
			pendingHeadsArgs(target, ms(now))...).Scan(&id, &stream)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var rows []OutboxRow
		if coalesce {
			if _, err := tx.ExecContext(ctx, `UPDATE outbox SET status = ?, attempts = attempts + 1 WHERE stream = ? AND target = ? AND status = ?`,
				Delivering, stream, target, Pending); err != nil {
				return err
			}
			rows, err = s.queryOutbox(ctx, tx, `WHERE o.stream = ? AND o.target = ? AND o.status = ? ORDER BY o.id`, stream, target, Delivering)
		} else {
			if _, err := tx.ExecContext(ctx, `UPDATE outbox SET status = ?, attempts = attempts + 1 WHERE id = ? AND status = ?`,
				Delivering, id, Pending); err != nil {
				return err
			}
			rows, err = s.queryOutbox(ctx, tx, `WHERE o.id = ? AND o.status = ?`, id, Delivering)
		}
		if err != nil {
			return err
		}
		ids := make([]int64, len(rows))
		for i, r := range rows {
			ids[i] = r.ID
		}
		claim = &Claim{IDs: ids, Rows: rows}
		return nil
	})
	return claim, err
}

// SQLite caps bound variables at 32766; chunk IDs well below that so a large
// coalesced claim updates atomically without hitting the limit.
const claimUpdateChunk = 1000

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func (s *Store) updateClaim(ctx context.Context, c *Claim, setClause string, args ...any) error {
	if c == nil || len(c.IDs) == 0 {
		return errors.New("empty claim")
	}
	if len(c.IDs) <= claimUpdateChunk {
		return execClaimChunk(ctx, s.db, setClause, args, c.IDs)
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		for start := 0; start < len(c.IDs); start += claimUpdateChunk {
			end := min(start+claimUpdateChunk, len(c.IDs))
			if err := execClaimChunk(ctx, tx, setClause, args, c.IDs[start:end]); err != nil {
				return err
			}
		}
		return nil
	})
}

func execClaimChunk(ctx context.Context, e execer, setClause string, setArgs []any, ids []int64) error {
	var b strings.Builder
	b.WriteString(`UPDATE outbox SET `)
	b.WriteString(setClause)
	b.WriteString(` WHERE status = ? AND id IN (`)
	qArgs := make([]any, 0, len(setArgs)+1+len(ids))
	qArgs = append(qArgs, setArgs...)
	qArgs = append(qArgs, Delivering)
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
		qArgs = append(qArgs, id)
	}
	b.WriteByte(')')
	_, err := e.ExecContext(ctx, b.String(), qArgs...)
	return err
}

// Delivered marks every row of the claim delivered.
func (s *Store) Delivered(ctx context.Context, c *Claim, now time.Time) error {
	return s.updateClaim(ctx, c, `status = ?, delivered_at = ?, last_error = ''`, Delivered, ms(now))
}

// Failed returns the claim's rows to the queue at retryAt, or marks a row
// dead once it has used maxAttempts.
func (s *Store) Failed(ctx context.Context, c *Claim, retryAt time.Time, maxAttempts int, errMsg string) error {
	return s.updateClaim(ctx, c, `status = CASE WHEN attempts >= ? THEN ? ELSE ? END, next_attempt_at = ?, last_error = ?`,
		maxAttempts, Dead, Pending, ms(retryAt), truncate(errMsg))
}

// Release returns an in-flight claim to pending at now without counting the
// interrupted attempt or overwriting last_error.
func (s *Store) Release(ctx context.Context, c *Claim, now time.Time) error {
	return s.updateClaim(ctx, c, `status = ?, attempts = MAX(attempts - 1, 0), next_attempt_at = ?`, Pending, ms(now))
}

// ResetOrphanedDeliveries returns every delivering row left behind by a prior
// crash to pending at now. Call only after taking exclusive ownership of the DB.
func (s *Store) ResetOrphanedDeliveries(ctx context.Context, now time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE outbox SET status = ?, next_attempt_at = ? WHERE status = ?`,
		Pending, ms(now), Delivering)
	return err
}

// FailUnknownTargets marks pending rows for any target not in knownTargets as
// dead so rows for targets removed from config are not stranded pending.
func (s *Store) FailUnknownTargets(ctx context.Context, knownTargets []string, now time.Time) (int64, error) {
	known := make(map[string]bool, len(knownTargets))
	for _, t := range knownTargets {
		known[t] = true
	}
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT target FROM outbox WHERE status = ?`, Pending)
	if err != nil {
		return 0, err
	}
	var unknown []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return 0, err
		}
		if !known[name] {
			unknown = append(unknown, name)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	if len(unknown) == 0 {
		return 0, nil
	}
	var total int64
	err = s.tx(ctx, func(tx *sql.Tx) error {
		for _, name := range unknown {
			res, err := tx.ExecContext(ctx, `UPDATE outbox SET status = ?, attempts = attempts + 1, next_attempt_at = ?, last_error = ? WHERE status = ? AND target = ?`,
				Dead, ms(now), truncate(fmt.Sprintf("no target named %q in config", name)), Pending, name)
			if err != nil {
				return err
			}
			n, _ := res.RowsAffected()
			total += n
		}
		return nil
	})
	return total, err
}

// NextAttemptAt is when the next head for target becomes claimable. ok is false
// when nothing is claimably pending for target.
func (s *Store) NextAttemptAt(ctx context.Context, target string) (at time.Time, ok bool, err error) {
	var v sql.NullInt64
	err = s.db.QueryRowContext(ctx, `SELECT MIN(due) FROM (`+pendingHeads+`)`, pendingHeadsArgs(target)...).Scan(&v)
	return fromMS(v.Int64), v.Valid, err
}

// Outbox lists rows, newest first, optionally filtered by status.
func (s *Store) Outbox(ctx context.Context, status string, limit int) ([]OutboxRow, error) {
	if status == "" {
		return s.queryOutbox(ctx, s.db, `ORDER BY o.id DESC LIMIT ?`, limit)
	}
	return s.queryOutbox(ctx, s.db, `WHERE o.status = ? ORDER BY o.id DESC LIMIT ?`, status, limit)
}

// Retry makes a dead or pending row due now with a fresh attempt budget.
func (s *Store) Retry(ctx context.Context, id int64, now time.Time) error {
	res, err := s.db.ExecContext(ctx, `UPDATE outbox SET status = ?, attempts = 0, next_attempt_at = ? WHERE id = ? AND status IN (?, ?)`,
		Pending, ms(now), id, Dead, Pending)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}
