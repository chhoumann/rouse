package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Outbox row statuses.
const (
	Pending    = "pending"
	Delivering = "delivering"
	Delivered  = "delivered"
	Dead       = "dead"
)

// OutboxRow is one queued wake for one target, joined with its event.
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

// Claim is a leased group of outbox rows for one (stream, target), oldest
// first. The last row carries the latest state.
type Claim struct {
	Token string
	Rows  []OutboxRow
}

// Claim leases the oldest due row whose (stream, target) has no older
// undelivered row, so each stream delivers to each target in order. When
// coalesce reports true for the target, every undelivered row of the group
// joins the claim. A lease that expires (a crash mid-delivery) makes its rows
// claimable again. Claim returns nil when nothing is due.
func (s *Store) Claim(ctx context.Context, now time.Time, lease time.Duration, coalesce func(target string) bool) (*Claim, error) {
	var claim *Claim
	err := s.tx(ctx, func(tx *sql.Tx) error {
		var id int64
		var stream, target string
		err := tx.QueryRowContext(ctx, `
			SELECT o.id, o.stream, o.target FROM outbox o
			WHERE ((o.status = ? AND o.next_attempt_at <= ?) OR (o.status = ? AND o.lease_until <= ?))
			  AND NOT EXISTS (SELECT 1 FROM outbox p WHERE p.stream = o.stream AND p.target = o.target
			                  AND p.id < o.id AND p.status IN (?, ?))
			ORDER BY o.next_attempt_at, o.id LIMIT 1`,
			Pending, ms(now), Delivering, ms(now), Pending, Delivering).Scan(&id, &stream, &target)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		where, args := `WHERE o.id = ?`, []any{id}
		if coalesce(target) {
			where, args = `WHERE o.stream = ? AND o.target = ? AND o.status IN (?, ?)`, []any{stream, target, Pending, Delivering}
		}
		rows, err := s.queryOutbox(ctx, tx, where+` ORDER BY o.id`, args...)
		if err != nil {
			return err
		}
		token := newToken()
		ids := idList(rows)
		if _, err := tx.ExecContext(ctx, `UPDATE outbox SET status = ?, lease_until = ?, lease_token = ?, attempts = attempts + 1 WHERE id IN (`+placeholders(len(ids))+`)`,
			append([]any{Delivering, ms(now.Add(lease)), token}, ids...)...); err != nil {
			return err
		}
		for i := range rows {
			rows[i].Status = Delivering
			rows[i].Attempts++
		}
		claim = &Claim{Token: token, Rows: rows}
		return nil
	})
	return claim, err
}

// Delivered marks every row of the claim delivered. Rows whose lease was
// taken over by a later claim are left alone.
func (s *Store) Delivered(ctx context.Context, c *Claim, now time.Time) error {
	ids := idList(c.Rows)
	_, err := s.db.ExecContext(ctx, `UPDATE outbox SET status = ?, delivered_at = ?, last_error = '', lease_token = '' WHERE lease_token = ? AND id IN (`+placeholders(len(ids))+`)`,
		append([]any{Delivered, ms(now), c.Token}, ids...)...)
	return err
}

// Failed returns the claim's rows to the queue at retryAt, or marks a row
// dead once it has used maxAttempts.
func (s *Store) Failed(ctx context.Context, c *Claim, retryAt time.Time, maxAttempts int, errMsg string) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		for _, r := range c.Rows {
			status := Pending
			if r.Attempts >= maxAttempts {
				status = Dead
			}
			if _, err := tx.ExecContext(ctx, `UPDATE outbox SET status = ?, next_attempt_at = ?, last_error = ?, lease_token = '' WHERE id = ? AND lease_token = ?`,
				status, ms(retryAt), truncate(errMsg), r.ID, c.Token); err != nil {
				return err
			}
		}
		return nil
	})
}

// NextAttemptAt is when the earliest pending or leased row becomes claimable.
func (s *Store) NextAttemptAt(ctx context.Context) (at time.Time, ok bool, err error) {
	var v sql.NullInt64
	err = s.db.QueryRowContext(ctx, `
		SELECT MIN(t) FROM (
			SELECT next_attempt_at AS t FROM outbox WHERE status = ?
			UNION ALL SELECT lease_until FROM outbox WHERE status = ?)`, Pending, Delivering).Scan(&v)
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

func idList(rows []OutboxRow) []any {
	ids := make([]any, len(rows))
	for i, r := range rows {
		ids[i] = r.ID
	}
	return ids
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

func newToken() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}
