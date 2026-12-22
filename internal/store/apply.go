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
	// PollStarted, when non-zero, is recorded as watches.last_poll_at while now
	// timestamps the resulting snapshot, event, and outbox rows.
	PollStarted time.Time
}

type Update struct {
	Stream   string
	Subject  string
	WatchID  string // set for watches; the update is dropped if the watch is no longer active or has expired
	WatchRef string // external correlation key (--ref) carried into events and outbound envelopes
	Route    string
	// Fold makes active watches on Subject poll now in place of evaluating
	// this update. With no such watch, the update evaluates as usual.
	Fold          bool
	Targets       []string
	Args          map[string]string
	WebhookTarget string          // target name in Targets that receives Webhook JSON
	Webhook       json.RawMessage // serialized WebhookSpec for WebhookTarget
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
// Its now is the batch's observation time (for a poll, when it started);
// expiry checks sample s.now() inside the serialized transaction after BeginTx.
func (s *Store) Apply(ctx context.Context, now time.Time, b Batch) (Applied, error) {
	var out Applied
	duplicate := false
	err := s.tx(ctx, func(tx *sql.Tx) error {
		commitAt := s.now()
		if b.DeliveryID != "" {
			res, err := tx.StmtContext(ctx, s.stmts.insertDelivery).ExecContext(ctx, b.Route, b.DeliveryID, ms(now))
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
			if _, err := tx.StmtContext(ctx, s.stmts.countDelivery).ExecContext(ctx, ms(now), b.Route); err != nil {
				return err
			}
		}
		if b.Poll != "" {
			active, err := s.watchActiveAndUnexpired(ctx, tx, b.Poll, commitAt)
			if err != nil || !active {
				return err
			}
		}
		for _, u := range b.Updates {
			if err := s.applyUpdate(ctx, tx, now, commitAt, u, &out); err != nil {
				return err
			}
		}
		if b.Poll == "" {
			return nil
		}
		lastPoll := now
		if !b.PollStarted.IsZero() {
			lastPoll = b.PollStarted
		}
		var status string
		err := tx.StmtContext(ctx, s.stmts.finishPoll).QueryRowContext(ctx, ms(lastPoll), b.Poll).Scan(&status)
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
	err := s.stmts.cursor.QueryRowContext(ctx, stream).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return json.RawMessage("{}"), nil
	}
	if err != nil {
		return nil, err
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

// watchActiveAndUnexpired reports whether watch id exists, is active, and has
// not reached its expires_at deadline at now.
func (s *Store) watchActiveAndUnexpired(ctx context.Context, tx *sql.Tx, id string, now time.Time) (bool, error) {
	var status string
	var expiresMS int64
	err := tx.StmtContext(ctx, s.stmts.watchState).QueryRowContext(ctx, id).Scan(&status, &expiresMS)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if status != Active {
		return false, nil
	}
	if expiresMS > 0 && ms(now) >= expiresMS {
		return false, nil
	}
	return true, nil
}

func (s *Store) applyUpdate(ctx context.Context, tx *sql.Tx, now, commitAt time.Time, u Update, out *Applied) error {
	if u.Fold {
		commitMS := ms(commitAt)
		res, err := tx.ExecContext(ctx, `UPDATE watches SET next_poll_at = ? WHERE subject = ? AND status = '`+Active+`' AND (expires_at = 0 OR expires_at > ?)`, ms(now), u.Subject, commitMS)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			out.Nudged += int(n)
			return nil
		}
	}
	if u.WatchID != "" {
		active, err := s.watchActiveAndUnexpired(ctx, tx, u.WatchID, commitAt)
		if err != nil || !active {
			return err
		}
	}

	var prev transition.Snapshot
	var raw, prevCursor string
	err := tx.StmtContext(ctx, s.stmts.snapshot).QueryRowContext(ctx, u.Stream).Scan(&raw, &prevCursor)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		prevCursor = "{}"
	case err != nil:
		return err
	default:
		if err := transition.Decode([]byte(raw), &prev); err != nil {
			return err
		}
	}

	next, t, err := u.Eval(prev)
	if err != nil {
		return err
	}
	state := raw
	if !next.Same(prev) {
		b, err := transition.Canonical(next)
		if err != nil {
			return err
		}
		state = string(b)
	}
	nextCursor := prevCursor
	if len(u.Cursor) > 0 {
		if !json.Valid(u.Cursor) {
			return errors.New("invalid cursor JSON")
		}
		nextCursor = string(u.Cursor)
	}
	if state != raw || nextCursor != prevCursor {
		if _, err := tx.StmtContext(ctx, s.stmts.putSnapshot).ExecContext(ctx,
			u.Stream, u.Subject, state, nextCursor, ms(now)); err != nil {
			return err
		}
	} else if u.Route != "" {
		// Refresh updated_at on unchanged webhook route deliveries (e.g. firing
		// alert reminders) so active subjects are never pruned as idle.
		if _, err := tx.StmtContext(ctx, s.stmts.touchSnapshot).ExecContext(ctx, ms(now), u.Stream); err != nil {
			return err
		}
	}

	if t != nil {
		if err := s.insertEvent(ctx, tx, now, u, t); err != nil {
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

func (s *Store) insertEvent(ctx context.Context, tx *sql.Tx, now time.Time, u Update, t *transition.Transition) error {
	body, err := transition.Canonical(t)
	if err != nil {
		return err
	}
	res, err := tx.StmtContext(ctx, s.stmts.insertEvent).ExecContext(ctx,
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
		if target == u.WebhookTarget && len(u.Webhook) > 0 {
			webhook = string(u.Webhook)
		}
		if _, err := tx.StmtContext(ctx, s.stmts.insertOutbox).ExecContext(ctx,
			eventID, u.Stream, target, string(args), webhook, Pending, ms(now), ms(now)); err != nil {
			return err
		}
	}
	return nil
}
