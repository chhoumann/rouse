package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

var ErrDuplicate = errors.New("duplicate delivery")

// Batch is one atomic unit of observed change: a poll result or a webhook
// delivery, possibly covering several subjects.
type Batch struct {
	// Route and DeliveryID dedupe a webhook delivery. An empty DeliveryID skips dedupe.
	Route      string
	DeliveryID string
	Updates    []Update
	// Poll records a successful poll of this watch. Its next poll stays where
	// claiming it put it, or where a fold nudged it since.
	Poll string
}

type Update struct {
	Stream   string
	Subject  string
	WatchID  string // set for watches; the update is dropped if the watch is no longer active
	WatchRef string // external correlation key (--ref) carried into events and outbound envelopes
	Route    string
	// Fold makes active watches on Subject poll now in place of evaluating
	// this update. With no such watch, the update evaluates as usual.
	Fold    bool
	Targets []string
	Args    map[string]string
	Webhook json.RawMessage // serialized inline WebhookSpec when InlineWebhookTarget is in Targets
	// Cursor, when non-empty, replaces the stream's persisted cursor atomically
	// alongside the snapshot update. Empty preserves the prior cursor (or "{}"
	// for a new snapshot row).
	Cursor json.RawMessage
	Eval   func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error)
}

type Applied struct {
	Transitions int
	Nudged      int
	// Active reports whether Batch.Poll's watch is still active afterwards.
	Active bool
}

// Apply commits a batch in one transaction: the dedupe record, every
// snapshot, audit event and outbox row, and the poll bookkeeping. For a
// delivery seen before, it only counts the duplicate and returns ErrDuplicate.
// Its now is the batch's observation time, and for a poll, when it started.
func (s *Store) Apply(ctx context.Context, now time.Time, b Batch) (Applied, error) {
	var out Applied
	duplicate := false
	err := s.tx(ctx, func(tx *sql.Tx) error {
		if b.DeliveryID != "" {
			res, err := tx.ExecContext(ctx, `INSERT INTO seen_deliveries (route, delivery_id, seen_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING`,
				b.Route, b.DeliveryID, ms(now))
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				duplicate = true
				_, err := tx.ExecContext(ctx, `UPDATE webhook_routes SET duplicates = duplicates + 1 WHERE name = ?`, b.Route)
				return err
			}
		}
		if b.Route != "" {
			if _, err := tx.ExecContext(ctx, `UPDATE webhook_routes SET deliveries = deliveries + 1, last_delivery_at = ? WHERE name = ?`, ms(now), b.Route); err != nil {
				return err
			}
		}
		for _, u := range b.Updates {
			if err := applyUpdate(ctx, tx, now, u, &out); err != nil {
				return err
			}
		}
		if b.Poll == "" {
			return nil
		}
		if _, err := tx.ExecContext(ctx, `UPDATE watches SET last_poll_at = ?, last_error = '', consecutive_failures = 0, error_woken = 0 WHERE id = ?`,
			ms(now), b.Poll); err != nil {
			return err
		}
		status, err := watchStatus(ctx, tx, b.Poll)
		out.Active = status == Active
		return err
	})
	if err != nil {
		return Applied{}, err
	}
	if duplicate {
		return Applied{}, ErrDuplicate
	}
	return out, nil
}

// Cursor returns the persisted cursor JSON for stream, or "{}" when no
// snapshot exists yet.
func (s *Store) Cursor(ctx context.Context, stream string) (json.RawMessage, error) {
	var raw string
	err := s.db.QueryRowContext(ctx, `SELECT cursor FROM snapshots WHERE stream = ?`, stream).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return json.RawMessage("{}"), nil
	}
	if err != nil {
		return nil, err
	}
	if raw == "" {
		return json.RawMessage("{}"), nil
	}
	return json.RawMessage(raw), nil
}

func watchStatus(ctx context.Context, tx *sql.Tx, id string) (string, error) {
	var status string
	err := tx.QueryRowContext(ctx, `SELECT status FROM watches WHERE id = ?`, id).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return status, err
}

func applyUpdate(ctx context.Context, tx *sql.Tx, now time.Time, u Update, out *Applied) error {
	if u.Fold {
		nowMS := ms(now)
		res, err := tx.ExecContext(ctx, `UPDATE watches SET next_poll_at = ? WHERE subject = ? AND status = ? AND (expires_at = 0 OR expires_at > ?)`, nowMS, u.Subject, Active, nowMS)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			out.Nudged += int(n)
			return nil
		}
	}
	if u.WatchID != "" {
		status, err := watchStatus(ctx, tx, u.WatchID)
		if err != nil || status != Active {
			return err
		}
	}

	var prev transition.Snapshot
	var raw, prevCursor string
	err := tx.QueryRowContext(ctx, `SELECT state, cursor FROM snapshots WHERE stream = ?`, u.Stream).Scan(&raw, &prevCursor)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		prevCursor = "{}"
	case err != nil:
		return err
	default:
		if prevCursor == "" {
			prevCursor = "{}"
		}
		if err := transition.Decode([]byte(raw), &prev); err != nil {
			return err
		}
	}

	next, t, err := u.Eval(prev)
	if err != nil {
		return err
	}
	state, err := transition.Canonical(next)
	if err != nil {
		return err
	}
	nextCursor := prevCursor
	if len(u.Cursor) > 0 {
		if !json.Valid(u.Cursor) {
			return errors.New("invalid cursor JSON")
		}
		nextCursor = string(u.Cursor)
	}
	if string(state) != raw || nextCursor != prevCursor {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO snapshots (stream, subject, state, cursor, updated_at) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(stream) DO UPDATE SET state = excluded.state, cursor = excluded.cursor, updated_at = excluded.updated_at`,
			u.Stream, u.Subject, string(state), nextCursor, ms(now)); err != nil {
			return err
		}
	}

	if t != nil {
		if err := insertEvent(ctx, tx, now, u, t); err != nil {
			return err
		}
		out.Transitions++
	}
	if next.Completed && u.WatchID != "" {
		if _, err := tx.ExecContext(ctx, `UPDATE watches SET status = ? WHERE id = ?`, Completed, u.WatchID); err != nil {
			return err
		}
	}
	return nil
}

func insertEvent(ctx context.Context, tx *sql.Tx, now time.Time, u Update, t *transition.Transition) error {
	body, err := transition.Canonical(t)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO events (stream, subject, watch_id, watch_ref, route, kind, summary, transition, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		u.Stream, u.Subject, u.WatchID, u.WatchRef, u.Route, string(t.Kind), transition.Summary(u.Subject, *t), string(body), ms(now))
	if err != nil {
		return err
	}
	eventID, err := res.LastInsertId()
	if err != nil {
		return err
	}
	args := []byte("{}")
	if u.Args != nil {
		if args, err = json.Marshal(u.Args); err != nil {
			return err
		}
	}
	for _, target := range u.Targets {
		webhook := ""
		if target == InlineWebhookTarget && len(u.Webhook) > 0 {
			webhook = string(u.Webhook)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO outbox (event_id, stream, target, args, webhook, status, next_attempt_at, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			eventID, u.Stream, target, string(args), webhook, Pending, ms(now), ms(now)); err != nil {
			return err
		}
	}
	return nil
}
