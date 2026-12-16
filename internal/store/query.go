package store

import (
	"context"
	"encoding/json"
	"time"
)

type Event struct {
	ID         int64
	Stream     string
	Subject    string
	WatchID    string
	Route      string
	Kind       string
	Summary    string
	Transition json.RawMessage
	CreatedAt  time.Time
}

// Events lists events newest first, optionally only those for subject.
func (s *Store) Events(ctx context.Context, subject string, limit int) ([]Event, error) {
	query, args := `SELECT id, stream, subject, watch_id, route, kind, summary, transition, created_at FROM events`, []any{}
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
		if err := rows.Scan(&e.ID, &e.Stream, &e.Subject, &e.WatchID, &e.Route, &e.Kind, &e.Summary, &tr, &created); err != nil {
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
	res, err := s.db.ExecContext(ctx, `DELETE FROM seen_deliveries WHERE seen_at < ?`, ms(cutoff))
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
