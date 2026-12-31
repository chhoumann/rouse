package outbox

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/trace"
	"github.com/chhoumann/rouse/internal/transition"
)

type spanRig struct {
	t      *testing.T
	s      *store.Store
	w      *Worker
	now    time.Time
	path   string
	log    bytes.Buffer
	mu     sync.Mutex // a delivery that gives up does not wait for the bot
	answer int        // the bot's status, or 0 to hang until the delivery gives up
	hung   func()     // called when the bot hangs
	heads  []string
}

func newSpanRig(t *testing.T, cfg target.Config) *spanRig {
	r := &spanRig{t: t, now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), path: filepath.Join(t.TempDir(), "rouse.db"), answer: http.StatusOK, hung: func() {}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body) // The server only sees a hangup past the body.
		r.mu.Lock()
		r.heads = append(r.heads, req.Header.Get("traceparent"))
		answer := r.answer
		r.mu.Unlock()
		if answer == 0 {
			r.hung()
			<-req.Context().Done()
			return
		}
		w.WriteHeader(answer)
	}))
	t.Cleanup(srv.Close)
	cfg.Type, cfg.URL = "webhook", srv.URL
	bot, err := target.New("bot", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if r.s, err = store.Open(r.path); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.s.Close() })
	r.w = &Worker{
		Store: r.s, Targets: map[string]*target.Target{"bot": bot}, Now: func() time.Time { return r.now },
		BackoffBase: time.Second, BackoffMax: time.Second, Log: slog.New(slog.DiscardHandler), Spans: trace.NewLogger(&r.log),
	}
	return r
}

// enqueue queues a wake from trace n, ingress span n.
func (r *spanRig) enqueue(n int, targetName string) {
	r.t.Helper()
	_, err := r.s.Apply(ctx, r.now, store.Batch{Updates: []store.Update{{
		Stream: "x", Subject: "x", Targets: []string{targetName}, Trace: trace.Context{TraceID: fmt.Sprintf("%032x", n), SpanID: fmt.Sprintf("%016x", n), Flags: "01"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": n}, emitInitialPolicy, r.now)
		},
	}}})
	if err != nil {
		r.t.Fatal(err)
	}
}

func (r *spanRig) setAnswer(code int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.answer = code
}

func (r *spanRig) deliver() {
	r.t.Helper()
	if ok, err := r.w.DeliverOne(ctx, "bot"); err != nil || !ok {
		r.t.Fatalf("DeliverOne = %v, %v", ok, err)
	}
}

// want checks the spans logged since the last call, each as "trace op status
// http_status outcome wait", where only a queue span has a wait. Every queue
// span must be a child of its trace's ingress, and every delivery a child of the
// queue span before it and the parent the bot saw.
func (r *spanRig) want(want ...string) {
	r.t.Helper()
	var got []string
	var queue string
	for line := range strings.Lines(r.log.String()) {
		var s struct {
			Trace  string `json:"trace_id"`
			Span   string `json:"span_id"`
			Parent string `json:"parent_id"`
			Op     string
			Status string
			MS     float64 `json:"duration_ms"`
			HTTP   *int    `json:"http_status"`
			Out    string  `json:"outcome"`
		}
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			r.t.Fatal(err)
		}
		f := []string{strings.TrimLeft(s.Trace, "0"), strings.TrimPrefix(s.Op, "rouse."), s.Status}
		if s.HTTP != nil {
			f = append(f, fmt.Sprint(*s.HTTP))
		}
		if s.Out != "" {
			f = append(f, s.Out)
		}
		switch s.Op {
		case trace.OpQueue:
			if queue = s.Span; s.Parent != s.Trace[16:] {
				r.t.Errorf("queue span is not a child of its ingress: %s", line)
			}
			f = append(f, fmt.Sprintf("%vms", s.MS))
		case trace.OpDeliver:
			r.mu.Lock()
			head := r.heads[len(r.heads)-1]
			r.mu.Unlock()
			if s.Parent != queue || head != "00-"+s.Trace+"-"+s.Span+"-01" {
				r.t.Errorf("delivery is not between queue span %s and traceparent %s: %s", queue, head, line)
			}
		}
		got = append(got, strings.Join(f, " "))
	}
	r.log.Reset()
	if !slices.Equal(got, want) {
		r.t.Fatalf("spans = %q\nwant    %q", got, want)
	}
}

func TestSpansOfRetriesAndDeath(t *testing.T) {
	r := newSpanRig(t, target.Config{DeliveryConfig: target.DeliveryConfig{MaxAttempts: 3, Timeout: "1s"}})
	r.enqueue(1, "bot")
	r.now = r.now.Add(time.Second)
	r.setAnswer(http.StatusServiceUnavailable)
	r.deliver()
	r.want("1 queue ok 1000ms", "1 deliver error 503 retry")
	r.now = r.now.Add(time.Second)
	r.setAnswer(0) // A delivery that times out got no status.
	r.deliver()
	r.want("1 queue ok 2000ms", "1 deliver error retry")
	r.now = r.now.Add(time.Second)
	r.setAnswer(http.StatusTeapot)
	r.deliver()
	r.want("1 queue ok 3000ms", "1 deliver error 418 dead")
	// An operator's retry stays in the trace.
	rows, _, err := r.s.OutboxPage(ctx, store.Dead, store.Page{Limit: 1})
	if err != nil || len(rows) != 1 {
		t.Fatalf("dead rows = %+v, %v", rows, err)
	}
	if err := r.s.Retry(ctx, rows[0].ID, r.now); err != nil {
		t.Fatal(err)
	}
	r.setAnswer(http.StatusOK)
	r.deliver()
	r.want("1 queue ok 3000ms", "1 deliver ok 200")
}

// A coalesced delivery belongs to its newest wake. Each earlier one ends its own
// trace in the queue once, however often the group was tried.
func TestSpansOfACoalescedBacklog(t *testing.T) {
	r := newSpanRig(t, target.Config{Coalesce: true, DeliveryConfig: target.DeliveryConfig{MaxAttempts: 2}})
	r.enqueue(1, "bot")
	r.now = r.now.Add(time.Second)
	r.enqueue(2, "bot")
	r.setAnswer(http.StatusServiceUnavailable)
	r.deliver()
	r.want("2 queue ok 0ms", "2 deliver error 503 retry")
	r.now = r.now.Add(time.Second)
	r.enqueue(3, "bot")
	r.now = r.now.Add(time.Second)
	r.deliver() // The last attempt of 1 and 2, but the first of 3.
	r.want("3 queue ok 1000ms", "3 deliver error 503 retry", "1 queue error dead 3000ms", "2 queue error dead 2000ms")
	r.enqueue(4, "bot")
	r.now = r.now.Add(time.Second)
	r.setAnswer(http.StatusOK)
	r.deliver()
	r.want("4 queue ok 1000ms", "4 deliver ok 200", "3 queue ok coalesced 2000ms")
}

func TestSpanOfADeliveryCutShort(t *testing.T) {
	r := newSpanRig(t, target.Config{DeliveryConfig: target.DeliveryConfig{MaxAttempts: 1}})
	r.enqueue(1, "bot")
	r.setAnswer(0)
	cctx, cancel := context.WithCancel(ctx)
	r.hung = cancel
	if _, err := r.w.DeliverOne(cctx, "bot"); err != nil {
		t.Fatal(err)
	}
	r.want("1 queue ok 0ms", "1 deliver error released")
}

func TestSpanOfAWakeForAnUnknownTarget(t *testing.T) {
	r := newSpanRig(t, target.Config{})
	r.enqueue(1, "gone")
	r.now = r.now.Add(time.Second)
	cctx, cancel := context.WithCancel(ctx)
	wake, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		r.w.reapUnknownLoop(cctx, []string{"bot"}, wake)
	}()
	wake <- struct{}{} // Received once the first pass is over.
	cancel()
	<-done
	r.want("1 queue error dead 1000ms")
}

// A row from before rouse kept traces delivers in a new one.
func TestSpansOfARowWithoutATrace(t *testing.T) {
	r := newSpanRig(t, target.Config{})
	r.enqueue(1, "bot")
	db, err := sql.Open("sqlite", r.path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE events SET trace_id = '', parent_span_id = '', trace_flags = ''`); err != nil {
		t.Fatal(err)
	}
	r.deliver()
	lines := strings.Split(strings.TrimSpace(r.log.String()), "\n")
	c, ok := trace.Parse(r.heads[0])
	if !ok || len(lines) != 2 || !strings.Contains(lines[0], `"trace_id":"`+c.TraceID+`"`) || !strings.Contains(lines[0], `"parent_id":""`) ||
		!strings.Contains(lines[1], `"span_id":"`+c.SpanID+`"`) {
		t.Fatalf("traceparent %q, spans:\n%s", r.heads[0], r.log.String())
	}
}
