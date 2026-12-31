package outbox

import (
	"context"
	"database/sql"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/store"
)

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// A claimed row blocks its stream, so an outcome the database refuses once (a
// full disk, a lock held past busy_timeout) must still be recorded without a
// restart.
func TestWorkerRecordsOutcomeAfterDatabaseWriteFailure(t *testing.T) {
	for _, tc := range []struct {
		name, refused string
		up            bool
	}{
		{"delivered", store.Delivered, true},
		{"failed", store.Pending, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "rouse.db")
			r := newRigAt(t, path, time.Millisecond)
			r.w.Now = nil
			refused := make(chan struct{}, 1)
			r.w.Log = slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
				select {
				case refused <- struct{}{}:
				default:
				}
				return len(p), nil
			}), &slog.HandlerOptions{Level: slog.LevelError}))
			r.rec.up = tc.up
			db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(`CREATE TRIGGER refuse BEFORE UPDATE OF status ON outbox
				WHEN OLD.status = 'delivering' AND NEW.status = '` + tc.refused + `'
				BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END`); err != nil {
				t.Fatal(err)
			}
			r.enqueue("firing")

			runCtx, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() { defer close(done); r.w.Run(runCtx) }()
			defer func() { cancel(); <-done }()

			select {
			case <-refused:
			case <-time.After(15 * time.Second):
				t.Fatal("the database never refused an outcome")
			}
			if _, err := db.Exec(`DROP TRIGGER refuse`); err != nil {
				t.Fatal(err)
			}
			r.rec.mu.Lock()
			r.rec.up = true
			r.rec.mu.Unlock()
			r.w.Notify()
			for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(time.Millisecond) {
				rows, _, err := r.s.OutboxPage(ctx, "", store.Page{Limit: 10})
				if err != nil {
					t.Fatal(err)
				}
				if rows[0].Status == store.Delivered {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("a wake the target answered is stuck %s after %d attempt(s)", rows[0].Status, rows[0].Attempts)
				}
			}
			if tc.up && r.rec.count() != 1 {
				t.Fatalf("target got %d wakes, want the accepted one once", r.rec.count())
			}
		})
	}
}
