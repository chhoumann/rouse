package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/chhoumann/rouse/internal/diagnostic"
	"github.com/chhoumann/rouse/internal/trace"
	"github.com/chhoumann/rouse/internal/transition"
)

const (
	Active    = "active"
	Completed = "completed"
	Expired   = "expired"
)

const (
	OriginAPI    = "api"
	OriginConfig = "config"
)

var (
	ErrConfigWatch = errors.New("config watch cannot be updated via the API")
	ErrNotActive   = errors.New("watch is not active")
)

// Watch is a polled subject. Spec is opaque watch spec JSON; the store never
// parses it. Changing Subject or ResetKey on a config watch resets it.
type Watch struct {
	ID                  string
	Subject             string
	ResetKey            string
	Ref                 string
	Spec                json.RawMessage
	Origin              string
	Status              string
	Interval            time.Duration
	TTL                 time.Duration
	ExpiresAt           time.Time
	NextPollAt          time.Time
	HoldUntil           time.Time // no poll before this: a rate limit or error backoff
	LastPollAt          time.Time
	LastError           string
	ConsecutiveFailures int
	ErrorWoken          bool
	CreatedAt           time.Time
}

const watchColumns = `id, subject, reset_key, ref, spec, origin, status, interval_ms, expires_at, next_poll_at, hold_until, last_poll_at, last_error, consecutive_failures, error_woken, created_at`

const (
	watchesByRefQuery       = `SELECT ` + watchColumns + ` FROM watches WHERE ref = ? AND ref != '' ORDER BY created_at, id`
	deleteWatchesByRefQuery = `SELECT id FROM watches WHERE ref = ? AND ref != '' AND status = '` + Active + `' ORDER BY created_at, id`
	nextExpiryAtQuery       = `SELECT MIN(expires_at) FROM watches INDEXED BY watches_expires WHERE status = '` + Active + `' AND expires_at > 0`
	expireDueWatchesQuery   = `SELECT ` + watchColumns + ` FROM watches INDEXED BY watches_expires WHERE status = '` + Active + `' AND expires_at > 0 AND expires_at <= ? ORDER BY expires_at, id`
)

func scanWatch(row interface{ Scan(...any) error }) (Watch, error) {
	var w Watch
	var spec string
	var interval, expires, next, hold, last, created int64
	var errorWoken int
	err := row.Scan(&w.ID, &w.Subject, &w.ResetKey, &w.Ref, &spec, &w.Origin, &w.Status, &interval, &expires, &next, &hold, &last, &w.LastError, &w.ConsecutiveFailures, &errorWoken, &created)
	w.Spec = json.RawMessage(spec)
	w.Interval = time.Duration(interval) * time.Millisecond
	w.ExpiresAt, w.NextPollAt, w.HoldUntil, w.LastPollAt, w.CreatedAt = fromMS(expires), fromMS(next), fromMS(hold), fromMS(last), fromMS(created)
	w.ErrorWoken = errorWoken != 0
	return w, err
}

// Route is a webhook route of the config.
type Route struct {
	Name string
	Fold bool
}

// Reconcile makes the database match the config in one transaction. The route
// table holds exactly routes, keeping the counters of routes that stay. A route
// that no longer folds evaluates its folded deliveries. Those of a removed route
// go with it, as the config no longer says where to send them. The
// config watches are exactly watches: a new or retargeted one is due at now,
// and multiple fresh watches sharing the same interval are staggered evenly
// across that interval to avoid lockstep polling bursts. A kept watch keeps its
// status, schedule and snapshot, except that an expired one given more time is
// active and due again. One whose subject or reset key changed starts over. The
// subject names the kind, but can hide part of the target, such as an http.json
// URL's query.
func (s *Store) Reconcile(ctx context.Context, routes []Route, watches []Watch, now time.Time) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		names, folding := []string{}, []string{}
		for _, r := range routes {
			names = append(names, r.Name)
			if r.Fold {
				folding = append(folding, r.Name)
			}
		}
		keep, err := json.Marshal(names)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM webhook_routes WHERE name NOT IN (SELECT value FROM json_each(?))`, string(keep)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM seen_deliveries WHERE route NOT IN (SELECT value FROM json_each(?))`, string(keep)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM folds WHERE route NOT IN (SELECT value FROM json_each(?))`, string(keep)); err != nil {
			return err
		}
		fold, err := json.Marshal(folding)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM fold_watches
			WHERE fold_id IN (SELECT id FROM folds WHERE route NOT IN (SELECT value FROM json_each(?)))`, string(fold)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM snapshots
			WHERE stream LIKE '["route",%'
			  AND json_valid(stream)
			  AND json_extract(stream, '$[0]') = 'route'
			  AND json_extract(stream, '$[1]') NOT IN (SELECT value FROM json_each(?))`, string(keep)); err != nil {
			return err
		}
		for _, name := range names {
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO webhook_routes (name) VALUES (?)`, name); err != nil {
				return err
			}
		}

		ids := make([]string, len(watches))
		var fresh []Watch
		for i, w := range watches {
			ids[i] = w.ID
			isFresh, err := reconcileWatch(ctx, tx, w, now)
			if err != nil {
				return err
			}
			if isFresh {
				fresh = append(fresh, w)
			}
		}
		if len(fresh) > 1 {
			counts := map[time.Duration]int{}
			for _, w := range fresh {
				counts[w.Interval]++
			}
			seen := map[time.Duration]int{}
			for _, w := range fresh {
				off := staggerOffset(seen[w.Interval], counts[w.Interval], w.Interval)
				seen[w.Interval]++
				if off > 0 {
					if _, err := tx.ExecContext(ctx, `UPDATE watches SET next_poll_at = ? WHERE id = ?`, ms(now.Add(off)), w.ID); err != nil {
						return err
					}
				}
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
		return s.releaseFolds(ctx, tx, now)
	})
}

func reconcileWatch(ctx context.Context, tx *sql.Tx, w Watch, now time.Time) (bool, error) {
	var subject, resetKey, origin string
	var createdAt int64
	err := tx.QueryRowContext(ctx, `SELECT subject, reset_key, origin, created_at FROM watches WHERE id = ?`, w.ID).Scan(&subject, &resetKey, &origin, &createdAt)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		expires := ms(w.ExpiresAt)
		if w.TTL > 0 {
			expires = ms(now.Add(w.TTL))
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO watches (id, subject, reset_key, ref, spec, origin, status, interval_ms, expires_at, next_poll_at, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			w.ID, w.Subject, w.ResetKey, w.Ref, string(w.Spec), OriginConfig, Active, w.Interval.Milliseconds(), expires, ms(now), ms(now))
		return err == nil, err
	case err != nil:
		return false, err
	case origin != OriginConfig:
		return false, fmt.Errorf("watch %s: the id belongs to a watch added through the API", w.ID)
	case subject == w.Subject && resetKey == w.ResetKey:
		expires := ms(w.ExpiresAt)
		if w.TTL > 0 {
			expires = ms(fromMS(createdAt).Add(w.TTL))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE watches SET ref = ?, spec = ?, interval_ms = ?, expires_at = ? WHERE id = ?`,
			w.Ref, string(w.Spec), w.Interval.Milliseconds(), expires, w.ID); err != nil {
			return false, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE watches SET status = ?, next_poll_at = MAX(hold_until, ?)
			WHERE id = ? AND status = ? AND (expires_at = 0 OR expires_at > ?)`,
			Active, ms(now), w.ID, Expired, ms(now))
		return false, err
	}
	expires := ms(w.ExpiresAt)
	if w.TTL > 0 {
		expires = ms(now.Add(w.TTL))
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE watches SET subject = ?, reset_key = ?, ref = ?, spec = ?, interval_ms = ?, expires_at = ?, status = ?, next_poll_at = ?, hold_until = 0, last_poll_at = 0, last_error = '', consecutive_failures = 0, error_woken = 0, failing_since = 0, created_at = ?
		WHERE id = ?`,
		w.Subject, w.ResetKey, w.Ref, string(w.Spec), w.Interval.Milliseconds(), expires, Active, ms(now), ms(now), w.ID); err != nil {
		return false, err
	}
	// Starting over, it cannot report the deliveries folded before.
	if _, err := tx.ExecContext(ctx, `DELETE FROM fold_watches WHERE watch_id = ?`, w.ID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fold_traces WHERE watch_id = ?`, w.ID); err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM snapshots WHERE stream = ?`, WatchStream(w.ID))
	return err == nil, err
}

func (s *Store) Watch(ctx context.Context, id string) (Watch, error) {
	w, err := scanWatch(s.db.QueryRowContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

// UpdateWatchInterval updates an active API watch's poll interval in place,
// rewriting its spec JSON via rewriteSpec and rescheduling next_poll_at while
// preserving ID, state, cursor, and history. It rejects missing, config, and
// non-active (completed/expired) watches without modifying them.
func (s *Store) UpdateWatchInterval(ctx context.Context, id string, interval time.Duration, rewriteSpec func(json.RawMessage) (json.RawMessage, error)) (Watch, error) {
	var updated Watch
	err := s.tx(ctx, func(tx *sql.Tx) error {
		commitAt := s.now()
		w, err := scanWatch(tx.QueryRowContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE id = ?`, id))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if w.Origin != OriginAPI {
			return fmt.Errorf("%w: %s is declared in config; edit rouse.yaml", ErrConfigWatch, id)
		}
		if w.Status != Active {
			return fmt.Errorf("%w: %s is %s", ErrNotActive, id, w.Status)
		}
		if !w.ExpiresAt.IsZero() && ms(commitAt) >= ms(w.ExpiresAt) {
			return fmt.Errorf("%w: %s has expired", ErrNotActive, id)
		}
		newSpec, err := rewriteSpec(w.Spec)
		if err != nil {
			return err
		}
		var hasFold bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM fold_watches WHERE watch_id = ?)`, id).Scan(&hasFold); err != nil {
			return err
		}
		var nextPoll time.Time
		if !w.LastPollAt.IsZero() {
			nextPoll = w.LastPollAt.Add(interval)
			if nextPoll.Before(commitAt) {
				nextPoll = commitAt
			}
		} else {
			nextPoll = commitAt
		}
		if w.HoldUntil.After(nextPoll) {
			nextPoll = w.HoldUntil
		}
		if hasFold && !w.NextPollAt.IsZero() && w.NextPollAt.Before(nextPoll) {
			nextPoll = w.NextPollAt
		}
		if _, err := tx.ExecContext(ctx, `UPDATE watches SET spec = ?, interval_ms = ?, next_poll_at = ? WHERE id = ?`,
			string(newSpec), interval.Milliseconds(), ms(nextPoll), id); err != nil {
			return err
		}
		updated, err = scanWatch(tx.QueryRowContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE id = ?`, id))
		return err
	})
	if err != nil {
		return Watch{}, err
	}
	return updated, nil
}

// WatchesFiltered lists watches oldest first, optionally filtered by external
// ref and/or status.
func (s *Store) WatchesFiltered(ctx context.Context, ref, status string) ([]Watch, error) {
	var (
		query string
		args  []any
	)
	switch {
	case ref != "" && status != "":
		query = `SELECT ` + watchColumns + ` FROM watches WHERE ref = ? AND ref != '' AND status = ? ORDER BY created_at, id`
		args = []any{ref, status}
	case ref != "":
		query = watchesByRefQuery
		args = []any{ref}
	case status != "":
		query = `SELECT ` + watchColumns + ` FROM watches WHERE status = ? ORDER BY created_at, id`
		args = []any{status}
	default:
		query = `SELECT ` + watchColumns + ` FROM watches ORDER BY created_at, id`
	}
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
		if err := deleteWatch(ctx, tx, id); err != nil {
			return err
		}
		return s.releaseFolds(ctx, tx, s.now())
	})
}

// DeleteWatchesByRef idempotently cancels all active watches matching ref by
// removing them and their snapshots in one transaction. Already-completed or
// expired watches are left untouched. Returns the cancelled watch IDs (empty
// slice when none matched).
func (s *Store) DeleteWatchesByRef(ctx context.Context, ref string) ([]string, error) {
	ids := []string{}
	if ref == "" {
		return ids, nil
	}
	err := s.tx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, deleteWatchesByRefQuery, ref)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, id := range ids {
			if err := deleteWatch(ctx, tx, id); err != nil {
				return err
			}
		}
		return s.releaseFolds(ctx, tx, s.now())
	})
	return ids, err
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
// poll a full interval out, so a crash mid-poll only delays it. When multiple
// watches share the same (next_poll_at, interval) cohort, it adds a
// deterministic stagger across [0, interval) so lockstep batches self-heal into
// evenly spaced polls without stretching mixed-interval or differently
// scheduled watches.
func (s *Store) ClaimDuePolls(ctx context.Context, now time.Time) ([]Watch, error) {
	var due []Watch
	nowMS := ms(now)
	err := s.tx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE status = ? AND next_poll_at <= ? AND (expires_at = 0 OR expires_at > ?) ORDER BY next_poll_at, id`, Active, nowMS, nowMS)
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
		type pollCohort struct {
			nextPollMS int64
			interval   time.Duration
		}
		counts := make(map[pollCohort]int, len(due))
		for _, w := range due {
			counts[pollCohort{ms(w.NextPollAt), w.Interval}]++
		}
		seen := make(map[pollCohort]int, len(counts))
		for _, w := range due {
			key := pollCohort{ms(w.NextPollAt), w.Interval}
			off := staggerOffset(seen[key], counts[key], w.Interval)
			seen[key]++
			next := now.Add(w.Interval).Add(off)
			if _, err := tx.ExecContext(ctx, `UPDATE watches SET next_poll_at = ? WHERE id = ?`, ms(next), w.ID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return due, nil
}

// staggerOffset spreads item i of count evenly across [0, interval).
func staggerOffset(i, count int, interval time.Duration) time.Duration {
	if count <= 1 || i <= 0 || interval <= 0 {
		return 0
	}
	return interval / time.Duration(count) * time.Duration(i)
}

// NextPollAt is when the next watch is due, of those that ClaimDuePolls would claim
// at now or later. One past its deadline waits for ExpireWatches instead. ok is
// false without any.
func (s *Store) NextPollAt(ctx context.Context, now time.Time) (at time.Time, ok bool, err error) {
	var v sql.NullInt64
	err = s.db.QueryRowContext(ctx, `SELECT MIN(next_poll_at) FROM watches WHERE status = ? AND (expires_at = 0 OR expires_at > ?)`, Active, ms(now)).Scan(&v)
	return fromMS(v.Int64), v.Valid, err
}

// NextExpiryAt is when the earliest active watch with an expiry deadline expires.
// ok is false when no active watch has an expiry.
func (s *Store) NextExpiryAt(ctx context.Context) (at time.Time, ok bool, err error) {
	var v sql.NullInt64
	err = s.db.QueryRowContext(ctx, nextExpiryAtQuery).Scan(&v)
	return fromMS(v.Int64), v.Valid, err
}

// ExpireResolution provides the delivery destinations for an expiring watch
// without coupling the store package to the watch spec JSON format.
type ExpireResolution struct {
	Targets       []string
	Args          map[string]string
	WebhookTarget string
	Webhook       json.RawMessage
	Trace         trace.Context
}

// ExpireWatches atomically retires every active watch whose expires_at has
// passed to status "expired" and enqueues a kind:"expired" transition event
// through the outbox in the same transaction. It samples s.now() inside the
// transaction after BeginTx.
func (s *Store) ExpireWatches(ctx context.Context, resolve func(Watch) (ExpireResolution, error)) ([]Watch, error) {
	var expired []Watch
	err := s.tx(ctx, func(tx *sql.Tx) error {
		now := s.now()
		rows, err := tx.QueryContext(ctx, expireDueWatchesQuery, ms(now))
		if err != nil {
			return err
		}
		var due []Watch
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
			res, err := tx.ExecContext(ctx, `UPDATE watches SET status = ? WHERE id = ? AND status = ?`, Expired, w.ID, Active)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				continue
			}
			state := map[string]any{}
			var raw string
			err = tx.QueryRowContext(ctx, `SELECT state FROM snapshots WHERE stream = ?`, WatchStream(w.ID)).Scan(&raw)
			switch {
			case errors.Is(err, sql.ErrNoRows):
			case err != nil:
				return err
			default:
				var snap transition.Snapshot
				if err := transition.Decode([]byte(raw), &snap); err != nil {
					return err
				}
				if snap.Fields != nil {
					state = snap.Fields
				}
			}
			dest, err := resolve(w)
			if err != nil {
				return err
			}
			tr := &transition.Transition{
				Kind:  transition.Expired,
				State: state,
				At:    now,
			}
			u := Update{
				Stream:        WatchStream(w.ID),
				Subject:       w.Subject,
				WatchID:       w.ID,
				WatchRef:      w.Ref,
				Targets:       dest.Targets,
				Args:          dest.Args,
				WebhookTarget: dest.WebhookTarget,
				Webhook:       dest.Webhook,
				Trace:         dest.Trace,
			}
			if err := s.insertEvent(ctx, tx, now, u, tr); err != nil {
				return err
			}
			w.Status = Expired
			expired = append(expired, w)
		}
		if len(expired) == 0 {
			return nil
		}
		return s.releaseFolds(ctx, tx, now)
	})
	return expired, err
}

// RecordPoll stores a failed or rate-limited poll that started at started,
// holding the next one until after. It samples s.now() inside the
// serialized write transaction after BeginTx and is a no-op if the watch is no
// longer active or has already reached expires_at.
func (s *Store) RecordPoll(ctx context.Context, id string, started, after time.Time, errMsg string) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		commitAt := s.now()
		if _, err := tx.ExecContext(ctx, `
			UPDATE watches SET last_poll_at = ?, next_poll_at = MAX(next_poll_at, ?), hold_until = ?, last_error = ?
			WHERE id = ? AND status = '`+Active+`' AND (expires_at = 0 OR expires_at > ?)`,
			ms(started), ms(after), ms(after), diagnostic.Truncate(errMsg), id, ms(commitAt)); err != nil {
			return err
		}
		return s.releaseFolds(ctx, tx, commitAt)
	})
}

// PollFailure describes a poll failure that counts toward outage detection and
// poll backoff (excluding rate-limit deferrals and shutdown cancellations).
type PollFailure struct {
	WatchID   string
	WatchRef  string
	Subject   string
	Started   time.Time
	ErrMsg    string
	Permanent bool
	// Threshold is how many transient failures in a row make an outage, and
	// OutageAfter how long polls must have been failing, counted from the start of
	// the first one. Either wakes, and 0 leaves it out.
	Threshold   int
	OutageAfter time.Duration
	// Backoff computes the next-poll delay from the watch's interval and the
	// incremented failure count. If nil, the next poll is not held back.
	Backoff       func(interval time.Duration, failures int) time.Duration
	Targets       []string
	Args          map[string]string
	WebhookTarget string
	Webhook       json.RawMessage
	Trace         trace.Context
}

// RecordPollFailure atomically increments consecutive_failures, holds the next
// poll back by Backoff once the error wake fires (until then it stays where
// claiming this one put it, or where a fold nudged it since), and emits at most
// one kind:"error" event and outbox wake per outage (on a permanent failure or
// once transient ones reach Threshold or OutageAfter). The error event carries the watch's last known snapshot state
// when one exists. It samples s.now() inside the serialized write transaction
// after BeginTx and is a no-op if the watch is no longer active or has already
// reached expires_at. It reports whether an error wake was enqueued.
func (s *Store) RecordPollFailure(ctx context.Context, f PollFailure) (bool, error) {
	var emitted bool
	err := s.tx(ctx, func(tx *sql.Tx) error {
		commitAt := s.now()
		var status string
		var expiresMS, intervalMS, since int64
		var failures, errorWoken int
		err := tx.QueryRowContext(ctx, `SELECT status, expires_at, interval_ms, consecutive_failures, error_woken, failing_since FROM watches WHERE id = ?`, f.WatchID).
			Scan(&status, &expiresMS, &intervalMS, &failures, &errorWoken, &since)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && status != Active) {
			return nil
		}
		if err != nil {
			return err
		}
		if expiresMS > 0 && ms(commitAt) >= expiresMS {
			return nil
		}
		if failures++; failures == 1 {
			since = ms(f.Started)
		}
		triggered := f.Permanent || (f.Threshold > 0 && failures >= f.Threshold) ||
			(f.OutageAfter > 0 && commitAt.Sub(fromMS(since)) >= f.OutageAfter)
		shouldWake := errorWoken == 0 && len(f.Targets) > 0 && triggered
		// error_woken stores 0 before an outage triggers, or the failure count
		// at which it triggered so exponential backoff starts at step 1 when
		// the error wake fires regardless of whether it was permanent or hit
		// the transient threshold.
		nextWoken := errorWoken
		if errorWoken == 0 && triggered {
			nextWoken = failures
		}
		var after time.Time
		if f.Backoff != nil && nextWoken > 0 {
			step := max(1, failures-nextWoken+1)
			after = commitAt.Add(f.Backoff(time.Duration(intervalMS)*time.Millisecond, step))
		}
		msg := diagnostic.Truncate(f.ErrMsg)
		if _, err := tx.ExecContext(ctx, `
			UPDATE watches
			SET last_poll_at = ?, next_poll_at = MAX(next_poll_at, ?), hold_until = ?, last_error = ?, consecutive_failures = ?, error_woken = ?, failing_since = ?
			WHERE id = ?`,
			ms(f.Started), ms(after), ms(after), msg, failures, nextWoken, since, f.WatchID); err != nil {
			return err
		}
		if shouldWake {
			state := map[string]any{}
			var raw string
			err := tx.QueryRowContext(ctx, `SELECT state FROM snapshots WHERE stream = ?`, WatchStream(f.WatchID)).Scan(&raw)
			switch {
			case errors.Is(err, sql.ErrNoRows):
			case err != nil:
				return err
			default:
				var snap transition.Snapshot
				if err := transition.Decode([]byte(raw), &snap); err != nil {
					return err
				}
				if snap.Fields != nil {
					state = snap.Fields
				}
			}
			tr := &transition.Transition{
				Kind:  transition.Error,
				State: state,
				Error: msg,
				At:    commitAt,
			}
			u := Update{
				Stream:        WatchStream(f.WatchID),
				Subject:       f.Subject,
				WatchID:       f.WatchID,
				WatchRef:      f.WatchRef,
				Targets:       f.Targets,
				Args:          f.Args,
				WebhookTarget: f.WebhookTarget,
				Webhook:       f.Webhook,
				Trace:         f.Trace,
			}
			if err := s.insertEvent(ctx, tx, commitAt, u, tr); err != nil {
				return err
			}
			emitted = true
		}
		return s.releaseFolds(ctx, tx, commitAt)
	})
	if err != nil {
		return false, err
	}
	return emitted, nil
}

// InsertWatchWithBaseline adds a watch and commits its initial observation in
// one serialized transaction, sampling s.now() AFTER BeginTx. When w.CreatedAt
// is zero, created_at is stamped to that commit timestamp; for relative w.TTL
// (> 0), expires_at is derived atomically as created_at + w.TTL so slow
// initial verification never produces expires_at < created_at. When an
// absolute w.ExpiresAt is already reached at commit time (e.g. a slow initial
// probe or write-lock contention crossed the deadline), it inserts the watch
// directly in status "expired" without applying the late observation and
// atomically enqueues one kind:"expired" event. It reports inserted=false, and
// changes nothing, when w.ID is taken.
func (s *Store) InsertWatchWithBaseline(ctx context.Context, w Watch, observedAt time.Time, initial *Update) (bool, Applied, error) {
	var inserted bool
	var out Applied
	err := s.tx(ctx, func(tx *sql.Tx) error {
		commitAt := s.now()
		createdAt := w.CreatedAt
		if createdAt.IsZero() {
			createdAt = commitAt
		}
		expiresAt := w.ExpiresAt
		if w.TTL > 0 {
			expiresAt = createdAt.Add(w.TTL)
		}
		nextPoll := w.NextPollAt
		if nextPoll.IsZero() {
			if w.LastPollAt.IsZero() {
				nextPoll = createdAt
			} else {
				nextPoll = createdAt.Add(w.Interval)
			}
		}
		// Compared as stored, in milliseconds, so this agrees with every later check.
		expiredAtCommit := !expiresAt.IsZero() && ms(commitAt) >= ms(expiresAt)
		status := Active
		lastPoll := w.LastPollAt
		if expiredAtCommit {
			status = Expired
			lastPoll = time.Time{}
			nextPoll = time.Time{}
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO watches (id, subject, reset_key, ref, spec, origin, status, interval_ms, expires_at, next_poll_at, last_poll_at, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO NOTHING`,
			w.ID, w.Subject, w.ResetKey, w.Ref, string(w.Spec), w.Origin, status, w.Interval.Milliseconds(), ms(expiresAt), ms(nextPoll), ms(lastPoll), ms(createdAt))
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return nil
		}
		inserted = true
		if expiredAtCommit {
			if initial != nil {
				tr := &transition.Transition{
					Kind:  transition.Expired,
					State: map[string]any{},
					At:    commitAt,
				}
				if err := s.insertEvent(ctx, tx, commitAt, *initial, tr); err != nil {
					return err
				}
				out.Transitions = 1
			}
		} else if initial != nil && initial.Eval != nil {
			if err := s.applyUpdate(ctx, tx, observedAt, commitAt, *initial, &out); err != nil {
				return err
			}
		}
		out.Watch, err = scanWatch(tx.QueryRowContext(ctx, `SELECT `+watchColumns+` FROM watches WHERE id = ?`, w.ID))
		out.Active = out.Watch.Status == Active
		return err
	})
	if err != nil {
		return false, Applied{}, err
	}
	return inserted, out, nil
}

func WatchStream(id string) string { return streamKey("watch", id) }

func RouteStream(route, subject string) string { return streamKey("route", route, subject) }

// streamKey is a JSON array, so no route or subject can alias another.
func streamKey(parts ...string) string {
	b, _ := transition.Canonical(parts)
	return string(b)
}
