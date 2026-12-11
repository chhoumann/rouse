package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

// ErrDuplicate reports a webhook delivery already seen within the dedupe TTL.
var ErrDuplicate = errors.New("duplicate delivery")

// Batch is one atomic unit of observed change: a poll result or a webhook
// delivery, possibly covering several subjects.
type Batch struct {
	// Route and DeliveryID dedupe a webhook delivery. An empty DeliveryID skips dedupe.
	Route      string
	DeliveryID string
	Updates    []Update
	// Poll records a successful poll of this watch, next due at PollNext.
	Poll     string
	PollNext time.Time
}

// Update evaluates one subject's snapshot inside the batch transaction.
type Update struct {
	Stream  string
	Subject string
	WatchID string // set for watches; the update is dropped if the watch is no longer active
	Route   string
	// Fold makes active watches on Subject poll now in place of evaluating
	// this update. With no such watch, the update evaluates as usual.
	Fold    bool
	Targets []string
	Args    map[string]string
	Eval    func(prev transition.Snapshot) (transition.Snapshot, []transition.Transition)
}

// Applied reports what a batch did.
type Applied struct {
	Transitions int
	Nudged      int
}

// Apply commits a batch in one transaction: the dedupe record, every
// snapshot, audit event and outbox row, and the poll bookkeeping. It returns
// ErrDuplicate, and changes nothing else, for a delivery seen before.
func (s *Store) Apply(ctx context.Context, now time.Time, b Batch) (Applied, error) {
	var out Applied
	err := s.tx(ctx, func(tx *sql.Tx) error {
		if b.DeliveryID != "" {
			res, err := tx.ExecContext(ctx, `INSERT INTO seen_deliveries (route, delivery_id, seen_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING`,
				b.Route, b.DeliveryID, ms(now))
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				return ErrDuplicate
			}
		}
		if b.Route != "" {
			if _, err := tx.ExecContext(ctx, `UPDATE webhook_routes SET deliveries = deliveries + 1, last_delivery_at = ? WHERE name = ?`, ms(now), b.Route); err != nil {
				return err
			}
		}
		for _, u := range b.Updates {
			n, err := applyUpdate(ctx, tx, now, u, &out)
			if err != nil {
				return err
			}
			out.Transitions += n
		}
		if b.Poll != "" {
			_, err := tx.ExecContext(ctx, `UPDATE watches SET last_poll_at = ?, next_poll_at = ?, last_error = '' WHERE id = ?`,
				ms(now), ms(b.PollNext), b.Poll)
			return err
		}
		return nil
	})
	if errors.Is(err, ErrDuplicate) && b.Route != "" {
		_, uerr := s.db.ExecContext(ctx, `UPDATE webhook_routes SET duplicates = duplicates + 1 WHERE name = ?`, b.Route)
		return out, errors.Join(err, uerr)
	}
	if err != nil {
		return Applied{}, err
	}
	return out, nil
}

func applyUpdate(ctx context.Context, tx *sql.Tx, now time.Time, u Update, out *Applied) (int, error) {
	if u.Fold {
		res, err := tx.ExecContext(ctx, `UPDATE watches SET next_poll_at = ? WHERE subject = ? AND status = ?`, ms(now), u.Subject, Active)
		if err != nil {
			return 0, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			out.Nudged += int(n)
			return 0, nil
		}
	}
	if u.WatchID != "" {
		var status string
		err := tx.QueryRowContext(ctx, `SELECT status FROM watches WHERE id = ?`, u.WatchID).Scan(&status)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return 0, err
		}
		if status != Active {
			return 0, nil
		}
	}

	var prev transition.Snapshot
	var raw string
	err := tx.QueryRowContext(ctx, `SELECT state FROM snapshots WHERE stream = ?`, u.Stream).Scan(&raw)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return 0, err
	default:
		if err := transition.Decode([]byte(raw), &prev); err != nil {
			return 0, err
		}
	}

	next, transitions := u.Eval(prev)
	state, err := transition.Canonical(next)
	if err != nil {
		return 0, err
	}
	if string(state) != raw {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO snapshots (stream, subject, state, updated_at) VALUES (?, ?, ?, ?)
			ON CONFLICT(stream) DO UPDATE SET state = excluded.state, updated_at = excluded.updated_at`,
			u.Stream, u.Subject, string(state), ms(now)); err != nil {
			return 0, err
		}
	}

	args, err := json.Marshal(u.Args)
	if err != nil {
		return 0, err
	}
	for _, t := range transitions {
		body, err := transition.Canonical(t)
		if err != nil {
			return 0, err
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO events (stream, subject, watch_id, route, kind, summary, transition, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			u.Stream, u.Subject, u.WatchID, u.Route, string(t.Kind), transition.Summary(u.Subject, t), string(body), ms(now))
		if err != nil {
			return 0, err
		}
		eventID, err := res.LastInsertId()
		if err != nil {
			return 0, err
		}
		for _, target := range u.Targets {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO outbox (event_id, stream, target, args, status, next_attempt_at, created_at)
				VALUES (?, ?, ?, ?, ?, ?, ?)`,
				eventID, u.Stream, target, string(args), Pending, ms(now), ms(now)); err != nil {
				return 0, err
			}
		}
	}

	if next.Completed && u.WatchID != "" {
		if _, err := tx.ExecContext(ctx, `UPDATE watches SET status = ? WHERE id = ?`, Completed, u.WatchID); err != nil {
			return 0, err
		}
	}
	return len(transitions), nil
}
