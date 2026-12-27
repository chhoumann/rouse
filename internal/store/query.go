package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"slices"
	"strings"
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

// Page selects rows by ID, so that rows added or pruned between two pages never
// repeat or hide others. Rows come newest first, or oldest first with After set.
type Page struct {
	Before int64  // only rows with a lower ID, unless 0
	After  *int64 // only rows with a higher ID, unless nil
	Limit  int    // at most this many rows; below 1 means no limit
}

// where is the rest of a query for p, which also keeps to rows whose column
// equals value unless value is empty. It asks for one row past the limit, for
// cutPage to find.
func (p Page) where(id, column, value string) (string, []any) {
	var conds []string
	var args []any
	and := func(cond string, arg any) {
		conds, args = append(conds, cond), append(args, arg)
	}
	if value != "" {
		and(column+" = ?", value)
	}
	if p.Before != 0 {
		and(id+" < ?", p.Before)
	}
	order := " DESC"
	if p.After != nil {
		and(id+" > ?", *p.After)
		order = " ASC"
	}
	query := ""
	if len(conds) > 0 {
		query = " WHERE " + strings.Join(conds, " AND ")
	}
	limit := int64(-1)
	if p.Limit > 0 && p.Limit < math.MaxInt64 {
		limit = int64(p.Limit) + 1
	}
	return query + " ORDER BY " + id + order + " LIMIT ?", append(args, limit)
}

// cutPage drops the row past p's limit, and reports whether there was one.
func cutPage[T any](rows []T, p Page) ([]T, bool) {
	if p.Limit > 0 && len(rows) > p.Limit {
		return rows[:p.Limit], true
	}
	return rows, false
}

// Events lists events newest first, optionally only those for subject. A limit
// below 1 means none.
func (s *Store) Events(ctx context.Context, subject string, limit int) ([]Event, error) {
	events, _, err := s.EventsPage(ctx, subject, Page{Limit: limit})
	return events, err
}

// EventsPage lists the events in p, optionally only those for subject, and
// reports whether the page left any out.
func (s *Store) EventsPage(ctx context.Context, subject string, p Page) ([]Event, bool, error) {
	where, args := p.where("id", "subject", subject)
	rows, err := s.db.QueryContext(ctx, `SELECT id, subject, watch_id, watch_ref, route, kind, summary, transition, created_at FROM events`+where, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var tr string
		var created int64
		if err := rows.Scan(&e.ID, &e.Subject, &e.WatchID, &e.WatchRef, &e.Route, &e.Kind, &e.Summary, &tr, &created); err != nil {
			return nil, false, err
		}
		e.Transition, e.CreatedAt = json.RawMessage(tr), fromMS(created)
		out = append(out, e)
	}
	out, more := cutPage(out, p)
	return out, more, rows.Err()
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
// its first failure until it is delivered, dead or dropped, also during an attempt.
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

// PruneDeliveries forgets the delivery IDs seen before cutoff.
func (s *Store) PruneDeliveries(ctx context.Context, cutoff time.Time) (deleted int64, err error) {
	err = s.pruneRows(ctx, pruneBatch, func(tx *sql.Tx, keys string) (bool, error) {
		n, err := deleteRows(ctx, tx, `DELETE FROM seen_deliveries WHERE rowid IN (SELECT value FROM json_each(?2)) AND seen_at < ?1`, ms(cutoff), keys)
		deleted += n
		return true, err
	}, `SELECT rowid FROM seen_deliveries WHERE seen_at < ?1`, ms(cutoff))
	return deleted, err
}

// pruneBatch is how many rows pruning deletes before it commits and queues for the
// write lock again. Writers take the lock in turn, so one that waits goes next,
// and without one pruning goes on at once. Deleting this many took
// 2 ms from the outbox and 7 ms from the events, and the commit another 7 to 9:
// far fewer spend their time on commits, and far more make writers wait.
const pruneBatch = 1000

// pruneToSizeBatch is pruneBatch for PruneToSize, which goes event by event.
// An event took some 60us, so this many take about as long as the commit.
const pruneToSizeBatch = 100

// PruneStats reports the number of rows a prune deleted, by table.
type PruneStats struct {
	Outbox    int64
	Events    int64
	Watches   int64
	Snapshots int64
}

// What PruneHistory deletes, with ?1 for the cutoff. Each holds for a row when it
// is listed and again when it is deleted, since others write in between.
const (
	agedOutbox = `status IN ('` + Delivered + `', '` + Dead + `', '` + Dropped + `')
		AND CASE
		      WHEN status = '` + Delivered + `' AND delivered_at > 0 THEN delivered_at
		      ELSE MAX(created_at, next_attempt_at)
		    END < ?1`
	agedEvents = `created_at < ?1 AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.event_id = events.id)`
	idleStream = `NOT EXISTS (
		SELECT 1 FROM outbox o INDEXED BY outbox_active_group
		WHERE o.stream = snapshots.stream AND o.` + activeOutbox + `)`
	// Never config watches, which Reconcile would recreate as active on restart.
	agedWatches = `origin = '` + OriginAPI + `' AND status IN ('` + Completed + `', '` + Expired + `')
		AND CASE
		      WHEN status = '` + Expired + `' AND expires_at > 0 THEN MAX(expires_at, last_poll_at, created_at)
		      ELSE MAX(last_poll_at, created_at, COALESCE((SELECT s.updated_at FROM snapshots s WHERE s.stream = json_array('watch', watches.id)), 0))
		    END < ?1
		AND NOT EXISTS (
		      SELECT 1 FROM outbox o INDEXED BY outbox_active_group
		      WHERE o.stream = json_array('watch', watches.id) AND o.` + activeOutbox + `)`
	watchSnapshot = `stream LIKE '["watch",%' AND json_valid(stream) AND json_extract(stream, '$[0]') = 'watch'`
	// Of a retired watch that stays, which is one the config declares.
	retiredSnapshots = watchSnapshot + ` AND EXISTS (
		SELECT 1 FROM watches w
		WHERE w.id = json_extract(snapshots.stream, '$[1]') AND w.status IN ('` + Completed + `', '` + Expired + `')
		  AND CASE
		        WHEN w.status = '` + Expired + `' AND w.expires_at > 0 THEN MAX(w.expires_at, w.last_poll_at, w.created_at)
		        ELSE MAX(w.last_poll_at, w.created_at, snapshots.updated_at)
		      END < ?1) AND ` + idleStream
	orphanSnapshots = watchSnapshot + ` AND ?1 = ?1
		AND NOT EXISTS (SELECT 1 FROM watches w WHERE w.id = json_extract(snapshots.stream, '$[1]')) AND ` + idleStream
	idleRouteSnapshots = `stream LIKE '["route",%' AND json_valid(stream) AND json_extract(stream, '$[0]') = 'route'
		AND updated_at < ?1
		AND NOT EXISTS (SELECT 1 FROM folds f WHERE f.route = json_extract(snapshots.stream, '$[1]') AND f.subject = snapshots.subject)
		AND ` + idleStream
)

// PruneHistory deletes aged history older than cutoff:
//   - delivered, dead and dropped outbox rows (pending and delivering rows are never deleted);
//   - unreferenced events;
//   - retired API watches (completed or expired, never config watches) with no
//     pending or delivering outbox rows, together with their snapshots;
//   - dead snapshots for retired config watches, orphaned watch snapshots, and
//     idle webhook route snapshots with no pending or delivering outbox rows
//     and no folded delivery waiting.
//
// Delivered outbox rows age from delivered_at (falling back to MAX(created_at,
// next_attempt_at)). Dead and dropped rows age from MAX(created_at,
// next_attempt_at), so a wake given up after retries keeps its full retention
// window. A large backlog goes over many transactions, so that it does not
// starve other writers.
func (s *Store) PruneHistory(ctx context.Context, cutoff time.Time) (PruneStats, error) {
	var st PruneStats
	for _, p := range []struct {
		table, key, aged string
		deleted          *int64
	}{
		{"outbox", "id", agedOutbox, &st.Outbox},
		{"events", "id", agedEvents, &st.Events},
		{"watches", "id", agedWatches, &st.Watches},
		{"snapshots", "stream", retiredSnapshots, &st.Snapshots},
		{"snapshots", "stream", orphanSnapshots, &st.Snapshots},
		{"snapshots", "stream", idleRouteSnapshots, &st.Snapshots},
	} {
		remove := `DELETE FROM ` + p.table + ` WHERE ` + p.key + ` IN (SELECT value FROM json_each(?2)) AND ` + p.aged
		err := s.pruneRows(ctx, pruneBatch, func(tx *sql.Tx, keys string) (bool, error) {
			n, err := deleteRows(ctx, tx, remove, ms(cutoff), keys)
			*p.deleted += n
			if err == nil && p.table == "watches" {
				n, err = deleteRows(ctx, tx, `
					DELETE FROM snapshots WHERE stream IN (
						SELECT json_array('watch', value) FROM json_each(?)
						WHERE NOT EXISTS (SELECT 1 FROM watches WHERE id = value))`, keys)
				st.Snapshots += n
			}
			return true, err
		}, `SELECT `+p.key+` FROM `+p.table+` WHERE `+p.aged, ms(cutoff))
		if err != nil {
			return st, err
		}
	}
	return st, nil
}

// PruneToSize deletes the oldest events that no pending or delivering wake needs,
// with their settled wakes, until the database uses at most maxBytes.
// It returns how much is in use then, which is more than maxBytes when what is
// left is not history. SQLite reuses the pages it frees, but does not shrink the
// file.
func (s *Store) PruneToSize(ctx context.Context, maxBytes int64) (st PruneStats, used int64, err error) {
	const usedQuery = `SELECT (page_count - freelist_count) * page_size FROM pragma_page_count, pragma_freelist_count, pragma_page_size`
	if err := s.db.QueryRowContext(ctx, usedQuery).Scan(&used); err != nil || used <= maxBytes {
		return st, used, err
	}
	const settled = `NOT EXISTS (SELECT 1 FROM outbox o WHERE o.event_id = events.id AND o.` + activeOutbox + `)`
	err = s.pruneRows(ctx, pruneToSizeBatch, func(tx *sql.Tx, keys string) (bool, error) {
		var ids []int64
		if err := json.Unmarshal([]byte(keys), &ids); err != nil {
			return false, err
		}
		// One event at a time, to delete no more than it takes.
		for _, id := range ids {
			var free bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE id = ? AND `+settled+`)`, id).Scan(&free); err != nil {
				return false, err
			}
			if !free { // An operator had one of its wakes tried again.
				continue
			}
			outbox, err := deleteRows(ctx, tx, `DELETE FROM outbox WHERE event_id = ?`, id)
			if err != nil {
				return false, err
			}
			events, err := deleteRows(ctx, tx, `DELETE FROM events WHERE id = ?`, id)
			if err != nil {
				return false, err
			}
			st.Outbox += outbox
			st.Events += events
			if err := tx.QueryRowContext(ctx, usedQuery).Scan(&used); err != nil || used <= maxBytes {
				return false, err
			}
		}
		return true, nil
	}, `SELECT id FROM events WHERE `+settled+` ORDER BY id`)
	return st, used, err
}

func deleteRows(ctx context.Context, tx *sql.Tx, query string, args ...any) (int64, error) {
	res, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// pruneRows calls remove with the keys that the query lists, as JSON arrays of at
// most size, until it reports that enough is gone. Each call has a
// transaction of its own. Listing the keys takes no write lock, so remove must
// check again that each row is one to delete.
func (s *Store) pruneRows(ctx context.Context, size int, remove func(tx *sql.Tx, keys string) (more bool, err error), query string, args ...any) error {
	keys, err := listKeys(ctx, s.db, query, args...)
	if err != nil {
		return err
	}
	for batch := range slices.Chunk(keys, size) {
		raw, err := json.Marshal(batch)
		if err != nil {
			return err
		}
		more := false
		err = s.tx(ctx, func(tx *sql.Tx) error {
			more, err = remove(tx, string(raw))
			return err
		})
		if err != nil || !more {
			return err
		}
	}
	return nil
}

func listKeys(ctx context.Context, db *sql.DB, query string, args ...any) ([]any, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []any
	for rows.Next() {
		var key any
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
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
