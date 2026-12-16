package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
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

// heads are the oldest undelivered row of each (stream, target) and when each
// becomes claimable. Only a head is ever claimed, so each stream delivers to
// each target in order. Any live lease on the same (stream, target) pushes
// due out to its expiry, so retrying an older row never steals a live lease.
const heads = `SELECT o.id, o.stream, o.target,
		MAX(CASE o.status WHEN ? THEN o.next_attempt_at ELSE o.lease_until END,
			COALESCE((SELECT MAX(d.lease_until) FROM outbox d WHERE d.stream = o.stream AND d.target = o.target AND d.status = ?), 0)) AS due
	FROM outbox o
	WHERE o.status IN (?, ?)
	  AND NOT EXISTS (SELECT 1 FROM outbox p WHERE p.stream = o.stream AND p.target = o.target
	                  AND p.id < o.id AND p.status IN (?, ?))`

func headsArgs(extra ...any) []any {
	return append([]any{Pending, Delivering, Pending, Delivering, Pending, Delivering}, extra...)
}

// Claim is a leased group of outbox rows for one (stream, target), oldest
// first. The last row carries the latest state.
type Claim struct {
	Token string
	Rows  []OutboxRow
}

// Claim leases the head that has been due longest. When coalesce reports true
// for its target, every undelivered row of its (stream, target) joins the
// claim. A lease that expires (a crash mid-delivery) makes its rows claimable
// again. Claim returns nil when nothing is due.
func (s *Store) Claim(ctx context.Context, now time.Time, lease time.Duration, coalesce func(target string) bool) (*Claim, error) {
	var claim *Claim
	err := s.tx(ctx, func(tx *sql.Tx) error {
		var id int64
		var stream, target string
		err := tx.QueryRowContext(ctx, `SELECT id, stream, target FROM (`+heads+`) WHERE due <= ? ORDER BY due, id LIMIT 1`,
			headsArgs(ms(now))...).Scan(&id, &stream, &target)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		where, args := `id = ?`, []any{id}
		if coalesce(target) {
			where, args = `stream = ? AND target = ? AND (status = ? OR (status = ? AND lease_until <= ?))`,
				[]any{stream, target, Pending, Delivering, ms(now)}
		}
		token := newToken()
		if _, err := tx.ExecContext(ctx, `UPDATE outbox SET status = ?, lease_until = ?, lease_token = ?, attempts = attempts + 1 WHERE `+where,
			append([]any{Delivering, ms(now.Add(lease)), token}, args...)...); err != nil {
			return err
		}
		rows, err := s.queryOutbox(ctx, tx, `WHERE o.lease_token = ? ORDER BY o.id`, token)
		if err != nil {
			return err
		}
		claim = &Claim{Token: token, Rows: rows}
		return nil
	})
	return claim, err
}

// Delivered marks every row of the claim delivered. Rows whose lease was
// taken over by a later claim are left alone.
func (s *Store) Delivered(ctx context.Context, c *Claim, now time.Time) error {
	if c == nil || c.Token == "" {
		return errors.New("empty claim token")
	}
	_, err := s.db.ExecContext(ctx, `UPDATE outbox SET status = ?, delivered_at = ?, last_error = '', lease_token = '' WHERE lease_token = ? AND status = ?`,
		Delivered, ms(now), c.Token, Delivering)
	return err
}

// Failed returns the claim's rows to the queue at retryAt, or marks a row
// dead once it has used maxAttempts.
func (s *Store) Failed(ctx context.Context, c *Claim, retryAt time.Time, maxAttempts int, errMsg string) error {
	if c == nil || c.Token == "" {
		return errors.New("empty claim token")
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE outbox SET status = CASE WHEN attempts >= ? THEN ? ELSE ? END,
			next_attempt_at = ?, last_error = ?, lease_token = ''
		WHERE lease_token = ? AND status = ?`,
		maxAttempts, Dead, Pending, ms(retryAt), truncate(errMsg), c.Token, Delivering)
	return err
}

// Release returns an in-flight claim to pending at now without counting the
// interrupted attempt or overwriting last_error.
func (s *Store) Release(ctx context.Context, c *Claim, now time.Time) error {
	if c == nil || c.Token == "" {
		return errors.New("empty claim token")
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE outbox SET status = ?, attempts = MAX(attempts - 1, 0), lease_token = '', lease_until = 0, next_attempt_at = ?
		WHERE lease_token = ? AND status = ?`,
		Pending, ms(now), c.Token, Delivering)
	return err
}

// ResetOrphanedDeliveries returns every delivering row left behind by a prior
// crash to pending at now. Call only after taking exclusive ownership of the DB.
func (s *Store) ResetOrphanedDeliveries(ctx context.Context, now time.Time) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE outbox SET status = ?, lease_token = '', lease_until = 0, next_attempt_at = ?
		WHERE status = ?`,
		Pending, ms(now), Delivering)
	return err
}

// NextAttemptAt is when the next head becomes claimable. ok is false when
// nothing is undelivered.
func (s *Store) NextAttemptAt(ctx context.Context) (at time.Time, ok bool, err error) {
	var v sql.NullInt64
	err = s.db.QueryRowContext(ctx, `SELECT MIN(due) FROM (`+heads+`)`, headsArgs()...).Scan(&v)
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

func newToken() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}
