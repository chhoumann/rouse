package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

type Event struct {
	ID         int64
	Stream     string
	Subject    string
	WatchID    string
	WatchRef   string
	Route      string
	Kind       string
	Summary    string
	Transition json.RawMessage
	CreatedAt  time.Time
}

// Events lists events newest first, optionally only those for subject.
func (s *Store) Events(ctx context.Context, subject string, limit int) ([]Event, error) {
	query, args := `SELECT id, stream, subject, watch_id, watch_ref, route, kind, summary, transition, created_at FROM events`, []any{}
	if subject != "" {
		query, args = query+` WHERE subject = ?`, append(args, subject)
	}
	rows, err := s.db.QueryContext(ctx, query+` ORDER BY id DESC LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var tr string
		var created int64
		if err := rows.Scan(&e.ID, &e.Stream, &e.Subject, &e.WatchID, &e.WatchRef, &e.Route, &e.Kind, &e.Summary, &tr, &created); err != nil {
			return nil, err
		}
		e.Transition, e.CreatedAt = json.RawMessage(tr), fromMS(created)
		out = append(out, e)
	}
	return out, rows.Err()
}

type RouteStats struct {
	Name           string
	Deliveries     int64
	Duplicates     int64
	LastDeliveryAt time.Time
}

func (s *Store) Routes(ctx context.Context) ([]RouteStats, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name, deliveries, duplicates, last_delivery_at FROM webhook_routes ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RouteStats
	for rows.Next() {
		var r RouteStats
		var last int64
		if err := rows.Scan(&r.Name, &r.Deliveries, &r.Duplicates, &last); err != nil {
			return nil, err
		}
		r.LastDeliveryAt = fromMS(last)
		out = append(out, r)
	}
	return out, rows.Err()
}

type Counts struct {
	Watches map[string]int
	Outbox  map[string]int
	Events  int
}

func (s *Store) Counts(ctx context.Context) (Counts, error) {
	c := Counts{Watches: map[string]int{}, Outbox: map[string]int{}}
	for table, into := range map[string]map[string]int{"watches": c.Watches, "outbox": c.Outbox} {
		rows, err := s.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM `+table+` GROUP BY status`)
		if err != nil {
			return c, err
		}
		for rows.Next() {
			var status string
			var n int
			if err := rows.Scan(&status, &n); err != nil {
				rows.Close()
				return c, err
			}
			into[status] = n
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return c, err
		}
	}
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&c.Events)
	return c, err
}

func (s *Store) PruneDeliveries(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.execWrite(ctx, `DELETE FROM seen_deliveries WHERE seen_at < ?`, ms(cutoff))
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

const (
	// pruneBatchSize bounds how many rows each pruning transaction deletes.
	pruneBatchSize = 1000
	// pruneBatchYield pauses between pruning transactions so concurrent Apply
	// and Claim writers waiting in SQLite's escalating busy_timeout backoff
	// reliably acquire the write lock instead of starving with SQLITE_BUSY.
	pruneBatchYield = 10 * time.Millisecond
)

func waitYield(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// PruneHistory deletes delivered and dead outbox rows older than cutoff, then
// deletes events older than cutoff that no remaining outbox row references.
// Delivered rows age from delivered_at (falling back to MAX(created_at,
// next_attempt_at)) and dead rows age from MAX(created_at, next_attempt_at) so
// a wake that died after retries keeps its full retention window. Active
// pending and delivering outbox rows and their referenced events are never
// deleted. Work runs in bounded transactions with a brief cancellable yield
// between batches so large backlogs do not starve concurrent writers.
func (s *Store) PruneHistory(ctx context.Context, cutoff time.Time) (outboxDeleted, eventsDeleted int64, err error) {
	cutoffMS := ms(cutoff)
	for {
		if err := ctx.Err(); err != nil {
			return outboxDeleted, eventsDeleted, err
		}
		var n int64
		err := s.tx(ctx, func(tx *sql.Tx) error {
			res, err := tx.ExecContext(ctx, `
				DELETE FROM outbox WHERE id IN (
					SELECT id FROM outbox
					WHERE status IN (?, ?)
					  AND CASE
					        WHEN status = ? AND delivered_at > 0 THEN delivered_at
					        ELSE MAX(created_at, next_attempt_at)
					      END < ?
					LIMIT ?
				)`, Delivered, Dead, Delivered, cutoffMS, pruneBatchSize)
			if err != nil {
				return err
			}
			n, err = res.RowsAffected()
			return err
		})
		if err != nil {
			return outboxDeleted, eventsDeleted, err
		}
		outboxDeleted += n
		if n < pruneBatchSize {
			break
		}
		if err := waitYield(ctx, pruneBatchYield); err != nil {
			return outboxDeleted, eventsDeleted, err
		}
	}
	if outboxDeleted > 0 {
		if err := waitYield(ctx, pruneBatchYield); err != nil {
			return outboxDeleted, eventsDeleted, err
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return outboxDeleted, eventsDeleted, err
		}
		var n int64
		err := s.tx(ctx, func(tx *sql.Tx) error {
			res, err := tx.ExecContext(ctx, `
				DELETE FROM events WHERE id IN (
					SELECT id FROM events
					WHERE created_at < ?
					  AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.event_id = events.id)
					LIMIT ?
				)`, cutoffMS, pruneBatchSize)
			if err != nil {
				return err
			}
			n, err = res.RowsAffected()
			return err
		})
		if err != nil {
			return outboxDeleted, eventsDeleted, err
		}
		eventsDeleted += n
		if n < pruneBatchSize {
			break
		}
		if err := waitYield(ctx, pruneBatchYield); err != nil {
			return outboxDeleted, eventsDeleted, err
		}
	}
	return outboxDeleted, eventsDeleted, nil
}

// Optimize asks SQLite to refresh query planner statistics for tables whose
// distribution has changed significantly.
func (s *Store) Optimize(ctx context.Context) error {
	_, err := s.execWrite(ctx, `PRAGMA optimize`)
	return err
}
