package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

type Event struct {
	ID         int64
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
	query, args := `SELECT id, subject, watch_id, watch_ref, route, kind, summary, transition, created_at FROM events`, []any{}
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
		if err := rows.Scan(&e.ID, &e.Subject, &e.WatchID, &e.WatchRef, &e.Route, &e.Kind, &e.Summary, &tr, &created); err != nil {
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
	Watches  map[string]int
	Outbox   map[string]int
	Events   int
	Folds    int
	Delivery DeliveryHealth
}

// DeliveryHealth describes the wakes targets refuse. A wake is retrying from
// its first failure until it is delivered or dead, also during an attempt.
type DeliveryHealth struct {
	Retrying            int
	OldestRetryingAt    time.Time // when the oldest of them was queued
	MaxRetryingAttempts int
	LastDeadAt          time.Time // of the dead rows still kept
}

const deliveryHealthQuery = `SELECT COUNT(*), COALESCE(MIN(created_at), 0), COALESCE(MAX(attempts), 0),
	(SELECT COALESCE(MAX(next_attempt_at), 0) FROM outbox WHERE status = '` + Dead + `')
	FROM outbox INDEXED BY outbox_active_group WHERE ` + activeOutbox + ` AND last_error != ''`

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
	if err := s.db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM folds)`).Scan(&c.Events, &c.Folds); err != nil {
		return c, err
	}
	var oldest, lastDead int64
	err := s.db.QueryRowContext(ctx, deliveryHealthQuery).Scan(&c.Delivery.Retrying, &oldest, &c.Delivery.MaxRetryingAttempts, &lastDead)
	c.Delivery.OldestRetryingAt, c.Delivery.LastDeadAt = fromMS(oldest), fromMS(lastDead)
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
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// PruneStats reports the number of rows deleted by each phase of PruneHistory.
type PruneStats struct {
	Outbox    int64
	Events    int64
	Watches   int64
	Snapshots int64
}

// PruneHistory deletes aged history older than cutoff in bounded transactions:
//   - delivered and dead outbox rows (pending and delivering rows are never deleted);
//   - unreferenced events;
//   - retired API watches (completed or expired, never config watches) with no
//     pending or delivering outbox rows, together with their snapshots;
//   - dead snapshots for retired config watches, orphaned watch snapshots, and
//     idle webhook route snapshots with no pending or delivering outbox rows
//     and no folded delivery waiting.
//
// Delivered outbox rows age from delivered_at (falling back to MAX(created_at,
// next_attempt_at)) and dead rows age from MAX(created_at, next_attempt_at) so
// a wake that died after retries keeps its full retention window. Work runs in
// bounded transactions with a brief cancellable yield between batches so large
// backlogs do not starve concurrent writers.
func (s *Store) PruneHistory(ctx context.Context, cutoff time.Time) (PruneStats, error) {
	var st PruneStats
	cutoffMS := ms(cutoff)

	runBatches := func(fn func(tx *sql.Tx) (int64, error)) (int64, error) {
		var total int64
		for {
			if err := ctx.Err(); err != nil {
				return total, err
			}
			var n int64
			err := s.tx(ctx, func(tx *sql.Tx) error {
				var err error
				n, err = fn(tx)
				return err
			})
			if err != nil {
				return total, err
			}
			total += n
			if n < pruneBatchSize {
				return total, nil
			}
			if err := waitYield(ctx, pruneBatchYield); err != nil {
				return total, err
			}
		}
	}

	yieldBetween := func(didWork bool) error {
		if !didWork {
			return nil
		}
		return waitYield(ctx, pruneBatchYield)
	}

	var err error
	st.Outbox, err = runBatches(func(tx *sql.Tx) (int64, error) {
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
			return 0, err
		}
		return res.RowsAffected()
	})
	if err != nil {
		return st, err
	}
	if err := yieldBetween(st.Outbox > 0); err != nil {
		return st, err
	}

	st.Events, err = runBatches(func(tx *sql.Tx) (int64, error) {
		res, err := tx.ExecContext(ctx, `
			DELETE FROM events WHERE id IN (
				SELECT id FROM events
				WHERE created_at < ?
				  AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.event_id = events.id)
				LIMIT ?
			)`, cutoffMS, pruneBatchSize)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	})
	if err != nil {
		return st, err
	}
	if err := yieldBetween(st.Events > 0); err != nil {
		return st, err
	}

	// Prune retired API watches (never config watches, which Reconcile would
	// recreate as active on restart) along with their snapshots.
	var watchSnaps int64
	st.Watches, err = runBatches(func(tx *sql.Tx) (int64, error) {
		rows, err := tx.QueryContext(ctx, `
			SELECT w.id FROM watches w
			WHERE w.origin = ?
			  AND w.status IN (?, ?)
			  AND CASE
			        WHEN w.status = ? AND w.expires_at > 0 THEN MAX(w.expires_at, w.last_poll_at, w.created_at)
			        ELSE MAX(w.last_poll_at, w.created_at, COALESCE((SELECT s.updated_at FROM snapshots s WHERE s.stream = json_array('watch', w.id)), 0))
			      END < ?
			  AND NOT EXISTS (
			        SELECT 1 FROM outbox o INDEXED BY outbox_active_group
			        WHERE o.stream = json_array('watch', w.id) AND o.`+activeOutbox+`
			      )
			LIMIT ?`, OriginAPI, Completed, Expired, Expired, cutoffMS, pruneBatchSize)
		if err != nil {
			return 0, err
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return 0, err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return 0, err
		}
		var batchSnaps int64
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, `DELETE FROM watches WHERE id = ?`, id); err != nil {
				return 0, err
			}
			res, err := tx.ExecContext(ctx, `DELETE FROM snapshots WHERE stream = ?`, WatchStream(id))
			if err != nil {
				return 0, err
			}
			if sn, _ := res.RowsAffected(); sn > 0 {
				batchSnaps += sn
			}
		}
		watchSnaps += batchSnaps
		return int64(len(ids)), nil
	})
	if err != nil {
		return st, err
	}
	st.Snapshots += watchSnaps
	if err := yieldBetween(st.Watches > 0); err != nil {
		return st, err
	}

	// Prune dead snapshots for retired watches still in watches (config watches),
	// orphaned watch snapshots, and idle webhook route snapshots.
	for _, deleteSnap := range []func(*sql.Tx) (int64, error){
		func(tx *sql.Tx) (int64, error) {
			res, err := tx.ExecContext(ctx, `
				DELETE FROM snapshots WHERE stream IN (
					SELECT s.stream FROM snapshots s
					JOIN watches w ON s.stream = json_array('watch', w.id)
					WHERE w.status IN (?, ?)
					  AND CASE
					        WHEN w.status = ? AND w.expires_at > 0 THEN MAX(w.expires_at, w.last_poll_at, w.created_at)
					        ELSE MAX(w.last_poll_at, w.created_at, s.updated_at)
					      END < ?
					  AND NOT EXISTS (
					        SELECT 1 FROM outbox o INDEXED BY outbox_active_group
					        WHERE o.stream = s.stream AND o.`+activeOutbox+`
					      )
					LIMIT ?
				)`, Completed, Expired, Expired, cutoffMS, pruneBatchSize)
			if err != nil {
				return 0, err
			}
			return res.RowsAffected()
		},
		func(tx *sql.Tx) (int64, error) {
			res, err := tx.ExecContext(ctx, `
				DELETE FROM snapshots WHERE stream IN (
					SELECT s.stream FROM snapshots s
					WHERE s.stream LIKE '["watch",%'
					  AND json_valid(s.stream)
					  AND json_extract(s.stream, '$[0]') = 'watch'
					  AND NOT EXISTS (SELECT 1 FROM watches w WHERE w.id = json_extract(s.stream, '$[1]'))
					  AND NOT EXISTS (
					        SELECT 1 FROM outbox o INDEXED BY outbox_active_group
					        WHERE o.stream = s.stream AND o.`+activeOutbox+`
					      )
					LIMIT ?
				)`, pruneBatchSize)
			if err != nil {
				return 0, err
			}
			return res.RowsAffected()
		},
		func(tx *sql.Tx) (int64, error) {
			res, err := tx.ExecContext(ctx, `
				DELETE FROM snapshots WHERE stream IN (
					SELECT s.stream FROM snapshots s
					WHERE s.stream LIKE '["route",%'
					  AND json_valid(s.stream)
					  AND json_extract(s.stream, '$[0]') = 'route'
					  AND s.updated_at < ?
					  AND NOT EXISTS (SELECT 1 FROM folds f WHERE f.route = json_extract(s.stream, '$[1]') AND f.subject = s.subject)
					  AND NOT EXISTS (
					        SELECT 1 FROM outbox o INDEXED BY outbox_active_group
					        WHERE o.stream = s.stream AND o.`+activeOutbox+`
					      )
					LIMIT ?
				)`, cutoffMS, pruneBatchSize)
			if err != nil {
				return 0, err
			}
			return res.RowsAffected()
		},
	} {
		n, err := runBatches(deleteSnap)
		st.Snapshots += n
		if err != nil {
			return st, err
		}
		if err := yieldBetween(n > 0); err != nil {
			return st, err
		}
	}

	return st, nil
}

// Optimize asks SQLite to refresh query planner statistics for tables whose
// distribution has changed significantly and runs a non-blocking PASSIVE WAL
// checkpoint.
func (s *Store) Optimize(ctx context.Context) error {
	if _, err := s.execWrite(ctx, `PRAGMA optimize`); err != nil {
		return err
	}
	_, err := s.execWrite(ctx, `PRAGMA wal_checkpoint(PASSIVE)`)
	return err
}
