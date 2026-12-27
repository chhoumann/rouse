package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/chhoumann/rouse/internal/trace"
)

const (
	Pending    = "pending"
	Delivering = "delivering"
	Delivered  = "delivered"
	Dead       = "dead"
	Dropped    = "dropped" // refused as its recipient is gone, which ends its watch and is no fault
)

type OutboxRow struct {
	ID            int64
	EventID       int64
	Subject       string
	WatchID       string
	WatchRef      string
	WatchOrigin   string // "" when the watch was gone before events recorded it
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
	Trace         trace.Context // the span that queued it; zero on rows from before rouse kept traces
}

const outboxColumns = `o.id, o.event_id, e.subject, e.watch_id, e.watch_ref, e.watch_origin, e.route, o.target, o.args, o.webhook, o.status,
	o.attempts, o.next_attempt_at, o.last_error, o.created_at, o.delivered_at, e.summary, e.transition, e.trace_id, e.parent_span_id, e.trace_flags`

func scanOutbox(rows *sql.Rows) (OutboxRow, error) {
	var r OutboxRow
	var args, webhook, tr string
	var next, created, delivered int64
	err := rows.Scan(&r.ID, &r.EventID, &r.Subject, &r.WatchID, &r.WatchRef, &r.WatchOrigin, &r.Route, &r.Target, &args, &webhook, &r.Status,
		&r.Attempts, &next, &r.LastError, &created, &delivered, &r.Summary, &tr, &r.Trace.TraceID, &r.Trace.SpanID, &r.Trace.Flags)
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

// scanOutboxRows reads and closes rows, the result of a query for outboxColumns.
func scanOutboxRows(rows *sql.Rows, err error) ([]OutboxRow, error) {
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

const activeOutbox = `status IN ('` + Pending + `', '` + Delivering + `')`

// pendingHeads are the oldest pending row of each (stream, target) for a
// target that has no delivery currently in flight. Only a head is ever
// claimed, so each stream delivers to each target in order and at most one
// delivery per (stream, target) is in flight at a time.
//
// Literal status predicates match the partial indexes outbox_active_due and
// outbox_active_group, and INDEXED BY pins both plans so stale sqlite_stat1
// statistics from a tiny queue can never flip the anti-joins or head scan back
// to a full table scan once historical settled rows accumulate.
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

// Claim is an in-flight group of outbox rows for one (stream, target), oldest
// first. The last row carries the latest state.
type Claim struct {
	Stream string
	Target string
	Rows   []OutboxRow
}

// Claim claims the head pending row for target that has been due longest. When
// coalesce is true, the pending rows of its (stream, target) behind it join the
// claim, up to the first that is not due: a retried head must not take along a
// row that its receiver asked to wait. Claim returns nil when nothing is due for
// target, and on any error, also when only the commit fails.
func (s *Store) Claim(ctx context.Context, target string, now time.Time, coalesce bool) (*Claim, error) {
	var claim *Claim
	err := s.tx(ctx, func(tx *sql.Tx) error {
		var id int64
		var stream string
		err := tx.StmtContext(ctx, s.stmts.claimHead).QueryRowContext(ctx, target, ms(now)).Scan(&id, &stream)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var rows []OutboxRow
		if coalesce {
			if _, err := tx.StmtContext(ctx, s.stmts.claimStream).ExecContext(ctx, Delivering, stream, target, ms(now)); err != nil {
				return err
			}
			rows, err = scanOutboxRows(tx.StmtContext(ctx, s.stmts.claimedStream).QueryContext(ctx, stream, target))
		} else {
			if _, err := tx.StmtContext(ctx, s.stmts.claimRow).ExecContext(ctx, Delivering, id, Pending); err != nil {
				return err
			}
			rows, err = scanOutboxRows(tx.StmtContext(ctx, s.stmts.claimedRow).QueryContext(ctx, id, Delivering))
		}
		if err != nil {
			return err
		}
		claim = &Claim{Stream: stream, Target: target, Rows: rows}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claim, nil
}

// Delivered marks every row of the claim delivered. Like Failed and Release, it
// commits even if ctx has ended, unless another process has locked the database.
func (s *Store) Delivered(ctx context.Context, c *Claim, now time.Time) error {
	if c == nil || c.Stream == "" || c.Target == "" {
		return errors.New("empty claim")
	}
	return s.settle(ctx, func(ctx context.Context) error {
		_, err := s.stmts.delivered.ExecContext(ctx, Delivered, ms(now), c.Stream, c.Target)
		return err
	})
}

// Failed returns the claim's rows to the queue at retryAt, or marks a row dead
// once it has used maxAttempts or if it was queued before queuedBefore. A dead
// row keeps the time it died in next_attempt_at. Bounding errMsg is up to the
// caller.
func (s *Store) Failed(ctx context.Context, c *Claim, retryAt time.Time, maxAttempts int, queuedBefore time.Time, errMsg string) error {
	if c == nil || c.Stream == "" || c.Target == "" {
		return errors.New("empty claim")
	}
	return s.settle(ctx, func(ctx context.Context) error {
		_, err := s.db.ExecContext(ctx, `
		UPDATE outbox INDEXED BY outbox_active_group
		SET status = CASE WHEN attempts >= ?1 OR created_at < ?2 THEN '`+Dead+`' ELSE '`+Pending+`' END,
			next_attempt_at = CASE WHEN attempts >= ?1 OR created_at < ?2 THEN ?3 ELSE ?4 END, last_error = ?5
		WHERE stream = ?6 AND target = ?7 AND `+activeOutbox+` AND status = '`+Delivering+`'`,
			maxAttempts, ms(queuedBefore), ms(s.now()), ms(retryAt), errMsg, c.Stream, c.Target)
		return err
	})
}

// Drop settles a claim whose recipient is gone as dropped, and deletes its watch
// if that is active, in one transaction. A dropped row keeps the time it was
// dropped in next_attempt_at. deleted is the watch, if this deleted it.
//
// It changes nothing and reports false unless the wake comes from a watch added
// through the API that sole says wakes nothing else. sole is not asked about a
// watch that is gone already.
func (s *Store) Drop(ctx context.Context, c *Claim, sole func(Watch) bool, errMsg string) (dropped bool, deleted *Watch, err error) {
	if c == nil || c.Stream == "" || c.Target == "" || len(c.Rows) == 0 {
		return false, nil, errors.New("empty claim")
	}
	last := c.Rows[len(c.Rows)-1]
	err = s.tx(ctx, func(tx *sql.Tx) error {
		w, err := scanWatch(tx.QueryRowContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE id = ?`, last.WatchID))
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if last.WatchOrigin != OriginAPI {
				return nil
			}
		case err != nil:
			return err
		case w.Origin != OriginAPI || !sole(w):
			return nil
		case w.Status == Active:
			if err := deleteWatch(ctx, tx, w.ID); err != nil {
				return err
			}
			if err := s.releaseFolds(ctx, tx, s.now()); err != nil {
				return err
			}
			deleted = &w
		}
		dropped = true
		_, err = tx.ExecContext(ctx, `
		UPDATE outbox INDEXED BY outbox_active_group
		SET status = ?, next_attempt_at = ?, last_error = ?
		WHERE stream = ? AND target = ? AND `+activeOutbox+` AND status = '`+Delivering+`'`,
			Dropped, ms(s.now()), errMsg, c.Stream, c.Target)
		return err
	})
	if err != nil {
		return false, nil, err
	}
	return dropped, deleted, nil
}

// Release returns an in-flight claim to pending at now without counting the
// interrupted attempt or overwriting last_error.
func (s *Store) Release(ctx context.Context, c *Claim, now time.Time) error {
	if c == nil || c.Stream == "" || c.Target == "" {
		return errors.New("empty claim")
	}
	return s.settle(ctx, func(ctx context.Context) error {
		_, err := s.db.ExecContext(ctx, `
		UPDATE outbox INDEXED BY outbox_active_group
		SET status = ?, attempts = MAX(attempts - 1, 0), next_attempt_at = ?
		WHERE stream = ? AND target = ? AND `+activeOutbox+` AND status = '`+Delivering+`'`,
			Pending, ms(now), c.Stream, c.Target)
		return err
	})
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
// dead so rows for targets removed from config are not stranded pending. It
// returns the Trace and CreatedAt of each.
func (s *Store) FailUnknownTargets(ctx context.Context, knownTargets []string, now time.Time) ([]OutboxRow, error) {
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
	query += ` RETURNING created_at,
		(SELECT trace_id FROM events WHERE id = event_id),
		(SELECT parent_span_id FROM events WHERE id = event_id),
		(SELECT trace_flags FROM events WHERE id = event_id)`
	var dead []OutboxRow
	err := s.tx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var r OutboxRow
			var created int64
			if err := rows.Scan(&created, &r.Trace.TraceID, &r.Trace.SpanID, &r.Trace.Flags); err != nil {
				return err
			}
			r.CreatedAt = fromMS(created)
			dead = append(dead, r)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return dead, nil
}

// NextAttemptAt is when the next head for target becomes claimable. ok is false
// when nothing is claimably pending for target.
func (s *Store) NextAttemptAt(ctx context.Context, target string) (at time.Time, ok bool, err error) {
	var v sql.NullInt64
	err = s.stmts.nextHead.QueryRowContext(ctx, target).Scan(&v)
	return fromMS(v.Int64), v.Valid, err
}

// Outbox lists rows, newest first, optionally filtered by status. A limit below
// 1 means none.
func (s *Store) Outbox(ctx context.Context, status string, limit int) ([]OutboxRow, error) {
	rows, _, err := s.OutboxPage(ctx, status, Page{Limit: limit})
	return rows, err
}

// OutboxPage lists the rows in p, optionally filtered by status, and reports
// whether the page left any out.
func (s *Store) OutboxPage(ctx context.Context, status string, p Page) ([]OutboxRow, bool, error) {
	where, args := p.where("o.id", "o.status", status)
	rows, err := scanOutboxRows(s.db.QueryContext(ctx, `SELECT `+outboxColumns+` FROM outbox o JOIN events e ON e.id = o.event_id`+where, args...))
	rows, more := cutPage(rows, p)
	return rows, more, err
}

// Retry makes a dead, dropped or pending row due now with a fresh attempt
// budget. It clears the last error, so that the row counts as retrying only once
// it fails again.
func (s *Store) Retry(ctx context.Context, id int64, now time.Time) error {
	res, err := s.execWrite(ctx, `UPDATE outbox SET status = ?, attempts = 0, next_attempt_at = ?, last_error = '' WHERE id = ? AND status IN (?, ?, ?)`,
		Pending, ms(now), id, Dead, Dropped, Pending)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}
