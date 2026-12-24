package daemon

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/transition"
)

func TestParseRetention(t *testing.T) {
	t.Parallel()
	valid := []struct {
		raw  string
		want time.Duration
	}{
		{"", 30 * 24 * time.Hour},
		{"30d", 30 * 24 * time.Hour},
		{"7d", 7 * 24 * time.Hour},
		{"720h", 720 * time.Hour},
		{"24h30m", 24*time.Hour + 30*time.Minute},
		{"0", 0},
		{"0s", 0},
		{"0d", 0},
		{"off", 0},
		{"OFF", 0},
	}
	for _, tc := range valid {
		got, err := parseRetention(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("parseRetention(%q) = (%v, %v), want (%v, nil)", tc.raw, got, err, tc.want)
		}
	}

	invalid := []string{"-1h", "-5d", "-0s", "d", "forever", "30days", "999999999d"}
	for _, raw := range invalid {
		if got, err := parseRetention(raw); err == nil {
			t.Errorf("parseRetention(%q) = %v, want error", raw, got)
		}
	}
}

func TestLoadConfigRetentionValues(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		yaml    string
		want    time.Duration
		wantErr bool
	}{
		{name: "omitted defaults to 30d", yaml: "dedupe_ttl: 24h\n", want: 30 * 24 * time.Hour},
		{name: "unquoted zero disables", yaml: "retention: 0\n", want: 0},
		{name: "off disables", yaml: "retention: off\n", want: 0},
		{name: "0s disables", yaml: "retention: 0s\n", want: 0},
		{name: "days", yaml: "retention: 14d\n", want: 14 * 24 * time.Hour},
		{name: "hours", yaml: "retention: 48h\n", want: 48 * time.Hour},
		{name: "bare nonzero number rejected", yaml: "retention: 5\n", wantErr: true},
		{name: "negative duration rejected", yaml: "retention: -1h\n", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "rouse.yaml")
			if err := os.WriteFile(path, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				if !tc.wantErr {
					t.Fatalf("LoadConfig: %v", err)
				}
				return
			}
			cfg.DB = filepath.Join(t.TempDir(), "rouse.db")
			d, err := New(cfg, Options{Log: slog.New(slog.DiscardHandler), Spans: io.Discard})
			if tc.wantErr {
				if err == nil {
					d.Close()
					t.Fatal("New succeeded, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer d.Close()
			if d.retention != tc.want {
				t.Fatalf("d.retention = %v, want %v", d.retention, tc.want)
			}
		})
	}
}

func TestDaemonPruneOnceHonorsRetention(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	seed := func(t *testing.T, s *store.Store) {
		t.Helper()
		ctx := context.Background()
		policy, err := transition.Compile(transition.PolicyConfig{EmitInitial: true})
		if err != nil {
			t.Fatal(err)
		}
		apply := func(stream string) {
			_, err := s.Apply(ctx, t0, store.Batch{Updates: []store.Update{{
				Stream: stream, Subject: stream, Targets: []string{"bot"},
				Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
					return transition.Evaluate(prev, transition.Observation{"v": 1}, policy, t0)
				},
			}}})
			if err != nil {
				t.Fatal(err)
			}
		}
		apply("delivered-stream")
		apply("pending-stream")

		c, err := s.Claim(ctx, "bot", t0, false)
		if err != nil || c == nil || c.Stream != "delivered-stream" {
			t.Fatalf("claim delivered-stream: %+v %v", c, err)
		}
		if err := s.Delivered(ctx, c, t0.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("prunes aged delivered history and keeps pending", func(t *testing.T) {
		var mu sync.Mutex
		now := t0
		d, err := New(Config{
			DB:        filepath.Join(t.TempDir(), "rouse.db"),
			Retention: "24h",
		}, Options{
			Log:   slog.New(slog.DiscardHandler),
			Spans: io.Discard,
			Now: func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return now
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		seed(t, d.store)

		mu.Lock()
		now = t0.Add(25 * time.Hour)
		mu.Unlock()
		d.pruneOnce(context.Background())

		counts, err := d.store.Counts(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if counts.Outbox[store.Delivered] != 0 || counts.Outbox[store.Pending] != 1 || counts.Events != 1 {
			t.Fatalf("counts after pruneOnce = %+v, want 0 delivered, 1 pending, 1 event", counts)
		}
	})

	t.Run("retention off preserves history", func(t *testing.T) {
		var mu sync.Mutex
		now := t0
		d, err := New(Config{
			DB:        filepath.Join(t.TempDir(), "rouse.db"),
			Retention: "off",
		}, Options{
			Log:   slog.New(slog.DiscardHandler),
			Spans: io.Discard,
			Now: func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return now
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		seed(t, d.store)

		mu.Lock()
		now = t0.Add(1000 * time.Hour)
		mu.Unlock()
		d.pruneOnce(context.Background())

		counts, err := d.store.Counts(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if counts.Outbox[store.Delivered] != 1 || counts.Outbox[store.Pending] != 1 || counts.Events != 2 {
			t.Fatalf("counts with retention off = %+v, want 1 delivered, 1 pending, 2 events", counts)
		}
	})
}
