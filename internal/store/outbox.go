package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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
	WatchRef      string
	Route         string
	Target        string
	Args          map[string]string
	Webhook       json.RawMessage
	Status        string
	Attempts      int
	NextAttemptAt time.Time
	LastError     string
	CreatedAt     time.Time
	DeliveredAt   time.Time
	Summary       string
	Transition    json.RawMessage
}

const outboxColumns = `o.id, o.event_id, o.stream, e.subject, e.watch_id, e.watch_ref, e.route, o.target, o.args, o.webhook, o.status,
	o.attempts, o.next_attempt_at, o.last_error, o.created_at, o.delivered_at, e.summary, e.transition`

func scanOutbox(rows *sql.Rows) (OutboxRow, error) {
	var r OutboxRow
	var args, webhook, tr string
	var next, created, delivered int64
	err := rows.Scan(&r.ID, &r.EventID, &r.Stream, &r.Subject, &r.WatchID, &r.WatchRef, &r.Route, &r.Target, &args, &webhook, &r.Status,
		&r.Attempts, &next, &r.LastError, &created, &delivered, &r.Summary, &tr)
	if err != nil {
		return r, err
	}
	r.NextAttemptAt, r.CreatedAt, r.DeliveredAt = fromMS(next), fromMS(created), fromMS(delivered)
	if webhook != "" {
		r.Webhook = json.RawMessage(webhook)
	}
	r.Transition = json.RawMessage(tr)
	return r, json.Unmarshal([]byte(args), &r.Args)
}

func (s *Store) queryOutbox(ctx context.Context, q queryer, where string, args ...any) ([]OutboxRow, error) {
	return s.queryOutboxIndexed(ctx, q, "", where, args...)
}

func (s *Store) queryOutboxIndexed(ctx context.Context, q queryer, index, where string, args ...any) ([]OutboxRow, error) {
	hint := ""
	if index != "" {
		hint = " INDEXED BY " + index
	}
	rows, err := q.QueryContext(ctx, `SELECT `+outboxColumns+` FROM outbox o`+hint+` JOIN events e ON e.id = o.event_id `+where, args...)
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

const activeOutbox = `status IN ('` + Pending + `', '` + Delivering + `')`

// pendingHeads are the oldest pending row of each (stream, target) for a
// target that has no delivery currently in flight. Only a head is ever
// claimed, so each stream delivers to each target in order and at most one
// delivery per (stream, target) is in flight at a time.
//
// Literal status predicates match the partial indexes outbox_active_due and
// outbox_active_group, and INDEXED BY pins both plans so stale sqlite_stat1
// statistics from a tiny queue can never flip the anti-joins or head scan back
// to a full table scan once historical delivered/dead rows accumulate.
const (
	pendingHeads = `SELECT o.id, o.stream, o.next_attempt_at AS due
	FROM outbox o INDEXED BY outbox_active_due
	WHERE o.target = ?
	  AND o.status = '` + Pending + `'
	  AND NOT EXISTS (SELECT 1 FROM outbox p INDEXED BY outbox_active_group
	                  WHERE p.stream = o.stream AND p.target = o.target
	                    AND p.` + activeOutbox + ` AND p.status = '` + Pending + `' AND p.id < o.id)
	  AND NOT EXISTS (SELECT 1 FROM outbox a INDEXED BY outbox_active_group
	                  WHERE a.stream = o.stream AND a.target = o.target
	                    AND a.` + activeOutbox + ` AND a.status = '` + Delivering + `')`
	claimQuery       = `SELECT id, stream FROM (` + pendingHeads + `) WHERE due <= ? ORDER BY due, id LIMIT 1`
	nextAttemptQuery = `SELECT MIN(due) FROM (` + pendingHeads + `)`
)

func pendingHeadsArgs(target string, extra ...any) []any {
	return append([]any{target}, extra...)
}

// Claim is an in-flight group of outbox rows for one (stream, target), oldest
// first. The last row carries the latest state.
type Claim struct {
	Stream string
	Target string
	Rows   []OutboxRow
}

// Claim claims the head pending row for target that has been due longest. When
// coalesce is true, every pending row of its (stream, target) joins the claim.
// Claim returns nil when nothing is due for target.
func (s *Store) Claim(ctx context.Context, target string, now time.Time, coalesce bool) (*Claim, error) {
	var claim *Claim
	err := s.tx(ctx, func(tx *sql.Tx) error {
		var id int64
		var stream string
		err := tx.QueryRowContext(ctx, claimQuery, pendingHeadsArgs(target, ms(now))...).Scan(&id, &stream)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var rows []OutboxRow
		if coalesce {
			if _, err := tx.ExecContext(ctx, `UPDATE outbox INDEXED BY outbox_active_group
				SET status = ?, attempts = attempts + 1
				WHERE stream = ? AND target = ? AND `+activeOutbox+` AND status = '`+Pending+`'`,
				Delivering, stream, target); err != nil {
				return err
			}
			rows, err = s.queryOutboxIndexed(ctx, tx, "outbox_active_group",
				`WHERE o.stream = ? AND o.target = ? AND o.`+activeOutbox+` AND o.status = '`+Delivering+`' ORDER BY o.id`, stream, target)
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
		claim = &Claim{Stream: stream, Target: target, Rows: rows}
		return nil
	})
	return claim, err
}

// Delivered marks every row of the claim delivered.
func (s *Store) Delivered(ctx context.Context, c *Claim, now time.Time) error {
	if c == nil || c.Stream == "" || c.Target == "" {
		return errors.New("empty claim")
	}
	_, err := s.execWrite(ctx, `UPDATE outbox INDEXED BY outbox_active_group
		SET status = ?, delivered_at = ?, last_error = ''
		WHERE stream = ? AND target = ? AND `+activeOutbox+` AND status = '`+Delivering+`'`,
		Delivered, ms(now), c.Stream, c.Target)
	return err
}

// Failed returns the claim's rows to the queue at retryAt, or marks a row
// dead once it has used maxAttempts.
func (s *Store) Failed(ctx context.Context, c *Claim, retryAt time.Time, maxAttempts int, errMsg string) error {
	if c == nil || c.Stream == "" || c.Target == "" {
		return errors.New("empty claim")
	}
	_, err := s.execWrite(ctx, `
		UPDATE outbox INDEXED BY outbox_active_group
		SET status = CASE WHEN attempts >= ? THEN ? ELSE ? END,
			next_attempt_at = ?, last_error = ?
		WHERE stream = ? AND target = ? AND `+activeOutbox+` AND status = '`+Delivering+`'`,
		maxAttempts, Dead, Pending, ms(retryAt), truncate(errMsg), c.Stream, c.Target)
	return err
}

// Release returns an in-flight claim to pending at now without counting the
// interrupted attempt or overwriting last_error.
func (s *Store) Release(ctx context.Context, c *Claim, now time.Time) error {
	if c == nil || c.Stream == "" || c.Target == "" {
		return errors.New("empty claim")
	}
	_, err := s.execWrite(ctx, `
		UPDATE outbox INDEXED BY outbox_active_group
		SET status = ?, attempts = MAX(attempts - 1, 0), next_attempt_at = ?
		WHERE stream = ? AND target = ? AND `+activeOutbox+` AND status = '`+Delivering+`'`,
		Pending, ms(now), c.Stream, c.Target)
	return err
}

// ResetOrphanedDeliveries returns every delivering row left behind by a prior
// crash to pending at now. Call only after taking exclusive ownership of the DB.
func (s *Store) ResetOrphanedDeliveries(ctx context.Context, now time.Time) error {
	_, err := s.execWrite(ctx, `UPDATE outbox INDEXED BY outbox_active_group
		SET status = ?, next_attempt_at = ?
		WHERE `+activeOutbox+` AND status = '`+Delivering+`'`,
		Pending, ms(now))
	return err
}

// FailUnknownTargets marks pending rows for any target not in knownTargets as
// dead so rows for targets removed from config are not stranded pending.
func (s *Store) FailUnknownTargets(ctx context.Context, knownTargets []string, now time.Time) (int64, error) {
	query := `UPDATE outbox INDEXED BY outbox_active_due
		SET status = ?, attempts = attempts + 1, next_attempt_at = ?,
		last_error = printf('no target named "%s" in config', target)
		WHERE status = '` + Pending + `'`
	args := []any{Dead, ms(now)}
	if len(knownTargets) > 0 {
		query += ` AND target NOT IN (?` + strings.Repeat(`,?`, len(knownTargets)-1) + `)`
		for _, t := range knownTargets {
			args = append(args, t)
		}
	}
	res, err := s.execWrite(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// NextAttemptAt is when the next head for target becomes claimable. ok is false
// when nothing is claimably pending for target.
func (s *Store) NextAttemptAt(ctx context.Context, target string) (at time.Time, ok bool, err error) {
	var v sql.NullInt64
	err = s.db.QueryRowContext(ctx, nextAttemptQuery, pendingHeadsArgs(target)...).Scan(&v)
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
	res, err := s.execWrite(ctx, `UPDATE outbox SET status = ?, attempts = 0, next_attempt_at = ? WHERE id = ? AND status IN (?, ?)`,
		Pending, ms(now), id, Dead, Pending)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}
