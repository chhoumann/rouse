package daemon

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// Run with a fixed iteration count, so every run sees databases of one size:
//
//	go test ./internal/daemon -run '^$' -bench . -benchmem -benchtime 2000x -count 5
//
// Commits fsync, so point TMPDIR at a tmpfs to measure rouse and not the disk.
// The p50, p95 and p99 metrics are wall time. On a busy machine their tail is
// time spent waiting for a core, which the cpu-p* metrics leave out: they are
// the CPU time the whole process spent during an op, garbage collection too.

var benchTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// latencies collects per-op durations and reports their percentiles.
type latencies struct {
	mu  sync.Mutex
	all []time.Duration
}

func (l *latencies) report(b *testing.B, prefix string) {
	slices.Sort(l.all)
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(l.all[(len(l.all)-1)*p/100].Nanoseconds())/1e3, fmt.Sprintf("%sp%d-us", prefix, p))
	}
}

func cpuTime(b *testing.B) time.Duration {
	var u syscall.Rusage
	check(b, syscall.Getrusage(syscall.RUSAGE_SELF, &u))
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

func measure(b *testing.B, op func(i int)) {
	b.Helper()
	wall, cpu := latencies{all: make([]time.Duration, 0, b.N)}, latencies{all: make([]time.Duration, 0, b.N)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		startCPU, start := cpuTime(b), time.Now()
		op(i)
		wall.all = append(wall.all, time.Since(start))
		cpu.all = append(cpu.all, cpuTime(b)-startCPU)
	}
	b.StopTimer()
	wall.report(b, "")
	cpu.report(b, "cpu-")
}

func check(b *testing.B, err error) {
	if err != nil {
		b.Helper()
		b.Fatal(err)
	}
}

// decoded round-trips v through JSON, the form polls and snapshots have.
func decoded(b *testing.B, v any) map[string]any {
	b.Helper()
	raw, err := transition.Canonical(v)
	check(b, err)
	var out map[string]any
	check(b, transition.Decode(raw, &out))
	return out
}

func benchComments(n, from int) []any {
	out := make([]any, n)
	for i := range out {
		id := 2_400_000_000 + from + n - i
		author := "alice"
		if i%4 == 0 {
			author = "review[bot]"
		}
		out[i] = map[string]any{
			"id": id, "kind": "comment", "author": author, "number": 100 + i%7,
			"body":       fmt.Sprintf("Comment %d: \"looks good\" to me, but see <https://example.com/%d>.\nThanks & regards", id, i),
			"created_at": benchTime.Add(time.Duration(from-i) * time.Minute).Format(time.RFC3339),
		}
	}
	return out
}

func benchPR(b *testing.B, comments int, failing bool) transition.Observation {
	checks := map[string]any{}
	for i := range 40 {
		checks[fmt.Sprintf("test (ubuntu-latest, shard %d)", i)] = "success"
	}
	if failing {
		checks["workflow:ci"] = "failure"
	}
	return decoded(b, map[string]any{
		"state": "open", "head_sha": "4f2a9c1d5e6b7a8c9d0e1f2a3b4c5d6e7f8a9b0c", "mergeable_state": "clean",
		"checks": checks, "reviews": map[string]any{"bob": "APPROVED"}, "comments": benchComments(comments, comments),
	})
}

func benchRepo(b *testing.B, issues int) transition.Observation {
	open, prs := map[string]any{}, map[string]any{}
	for i := range issues {
		open[fmt.Sprintf("#%d", i)] = map[string]any{"title": fmt.Sprintf("Issue number %d", i), "author": "alice", "labels": []any{"bug", "p1"}}
	}
	for i := range 50 {
		prs[fmt.Sprintf("#%d", 1000+i)] = map[string]any{"title": fmt.Sprintf("Pull %d", i), "author": "bob", "draft": false,
			"head_sha": "4f2a9c1d5e6b7a8c9d0e1f2a3b4c5d6e7f8a9b0c", "labels": []any{"deps"}}
	}
	return decoded(b, map[string]any{
		"issues": open, "prs": prs, "comments": benchComments(100, 100), "reviews": []any{},
		"workflows": map[string]any{"workflow:ci": "success", "workflow:release": "success"},
	})
}

func benchPolicy(b *testing.B, kind string) (Kind, transition.Policy) {
	b.Helper()
	k := newKinds(nil, nil)[kind]
	unlimited := 1 << 30
	bot, clean := `\[bot\]$`, "^workflow:Clean obsolete"
	policy, err := api.Resolve(k.Defaults(), api.PolicySpec{MaxNoisyWakes: &unlimited, Ignore: []transition.Filter{
		{Field: "comments", Match: transition.Match{"author": {Regex: bot}}},
		{Field: "checks", Match: transition.Match{"key": {Regex: clean}}},
	}})
	check(b, err)
	return k, policy
}

// baseline is the snapshot obs leaves behind, as the store reads it back.
func baseline(b *testing.B, k Kind, policy transition.Policy, obs transition.Observation) transition.Snapshot {
	b.Helper()
	snap, _, err := evaluateWatch(k, transition.Snapshot{}, obs, policy, benchTime)
	check(b, err)
	raw, err := transition.Canonical(snap)
	check(b, err)
	var out transition.Snapshot
	check(b, transition.Decode(raw, &out))
	return out
}

func BenchmarkEvaluate(b *testing.B) {
	for _, bc := range []struct {
		name, kind string
		prev, next transition.Observation
		want       transition.Kind
	}{
		{"PRUnchanged", "github.pr", benchPR(b, 30, false), benchPR(b, 30, false), ""},
		{"PRNoisy", "github.pr", benchPR(b, 30, false), benchPR(b, 32, false), transition.Noisy},
		{"PRSubstantive", "github.pr", benchPR(b, 30, false), benchPR(b, 30, true), transition.Substantive},
		{"RepoUnchanged", "github.repo", benchRepo(b, 200), benchRepo(b, 200), ""},
		{"RepoSubstantive", "github.repo", benchRepo(b, 200), benchRepo(b, 201), transition.Substantive},
	} {
		b.Run(bc.name, func(b *testing.B) {
			k, policy := benchPolicy(b, bc.kind)
			prev := baseline(b, k, policy, bc.prev)
			measure(b, func(int) {
				_, t, err := evaluateWatch(k, prev, bc.next, policy, benchTime)
				check(b, err)
				got := transition.Kind("")
				if t != nil {
					got = t.Kind
					transition.Summary("github.pr:acme/app#7", *t)
				}
				if got != bc.want {
					b.Fatalf("kind = %q, want %q", got, bc.want)
				}
			})
		})
	}
}

const benchSecret = "bench-secret"

var benchRoute = RouteConfig{
	Name: "alerts",
	RouteSpec: source.RouteSpec{
		Auth:           source.Auth{Type: "hmac-sha256", Header: "X-Signature", Prefix: "sha256=", SecretEnv: "BENCH_SECRET"},
		DeliveryHeader: "X-Delivery-Id",
		Items:          "alerts",
		Match:          transition.Match{"labels.severity": {In: []string{"page", "warn"}}},
		Subject:        "{{.labels.alertname}}:{{.labels.instance}}",
		Fields:         map[string]string{"status": "status", "summary": "annotations.summary", "value": "value"},
	},
	Targets: []string{"bot"},
}

// benchDelivery is an Alertmanager group of 10 alerts on hosts unique to group.
func benchDelivery(b *testing.B, group int, status, id string) *http.Request {
	b.Helper()
	alerts := make([]any, 10)
	for i := range alerts {
		alerts[i] = map[string]any{
			"status": status, "value": 0.93, "startsAt": benchTime, "generatorURL": "https://prometheus.example.com/graph?g0.expr=up",
			"labels":      map[string]any{"alertname": "HighCPU", "instance": fmt.Sprintf("host-%d-%d:9100", group, i), "severity": "page", "job": "node"},
			"annotations": map[string]any{"summary": "CPU above 90% for 5m", "runbook": "https://runbooks.example.com/high-cpu"},
		}
	}
	body, err := json.Marshal(map[string]any{"version": "4", "receiver": "rouse", "status": status, "alerts": alerts})
	check(b, err)
	mac := hmac.New(sha256.New, []byte(benchSecret))
	mac.Write(body)
	req := httptest.NewRequest(http.MethodPost, "/hooks/alerts", bytes.NewReader(body))
	req.Header.Set("X-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set("X-Delivery-Id", id)
	return req
}

func BenchmarkWebhookParse(b *testing.B) {
	b.Setenv("BENCH_SECRET", benchSecret)
	route, err := source.NewRoute(benchRoute.RouteSpec)
	check(b, err)
	reqs := make([]*http.Request, b.N)
	for i := range reqs {
		reqs[i] = benchDelivery(b, 0, "firing", "d")
	}
	measure(b, func(i int) {
		del, err := route.ParseRequest(nil, reqs[i])
		check(b, err)
		if len(del.Items) != 10 {
			b.Fatalf("%d items", len(del.Items))
		}
	})
}

func benchDaemon(b *testing.B) *Daemon {
	b.Helper()
	b.Setenv("BENCH_SECRET", benchSecret)
	d, err := New(Config{
		DB:      filepath.Join(b.TempDir(), "rouse.db"),
		Targets: map[string]target.Config{"bot": {Type: "webhook", URL: "http://127.0.0.1:1"}},
		Routes:  []RouteConfig{benchRoute},
	}, Options{Log: slog.New(slog.DiscardHandler), Spans: io.Discard})
	check(b, err)
	b.Cleanup(func() { d.Close() })
	return d
}

func serveHook(b *testing.B, h http.Handler, req *http.Request) {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		b.Errorf("hook: %d %s", rec.Code, rec.Body)
	}
}

// BenchmarkHook is one signed delivery of 10 alerts through the HTTP handler
// to its commit. Firing wakes 10 times, Reminder repeats the stored state.
func BenchmarkHook(b *testing.B) {
	for _, name := range []string{"Firing", "Reminder"} {
		b.Run(name, func(b *testing.B) {
			h := benchDaemon(b).handler(false)
			serveHook(b, h, benchDelivery(b, 0, "resolved", "first"))
			reqs := make([]*http.Request, b.N)
			for i := range reqs {
				status := "resolved"
				if name == "Firing" && i%2 == 0 {
					status = "firing"
				}
				reqs[i] = benchDelivery(b, 0, status, fmt.Sprint(i))
			}
			measure(b, func(i int) { serveHook(b, h, reqs[i]) })
		})
	}
}

// BenchmarkHookSustained is 8 senders posting waking deliveries at once while
// a worker drains the outbox.
func BenchmarkHookSustained(b *testing.B) {
	const senders = 8
	d := benchDaemon(b)
	h := d.handler(false)
	reqs := make([]*http.Request, b.N)
	for i := range reqs {
		reqs[i] = benchDelivery(b, i%64, []string{"firing", "resolved"}[i/64%2], fmt.Sprint(i))
	}
	ctx, cancel := context.WithCancel(context.Background())
	var drain sync.WaitGroup
	drain.Go(func() {
		for ctx.Err() == nil {
			c, err := d.store.Claim(context.Background(), "bot", time.Now(), false)
			if err != nil {
				b.Error(err)
				return
			}
			if c == nil {
				time.Sleep(time.Millisecond)
			} else if err := d.store.Delivered(context.Background(), c, time.Now()); err != nil {
				b.Error(err)
				return
			}
		}
	})
	var l latencies
	var next atomic.Int64
	var wg sync.WaitGroup
	b.ReportAllocs()
	b.ResetTimer()
	for range senders {
		wg.Go(func() {
			for i := int(next.Add(1)) - 1; i < b.N; i = int(next.Add(1)) - 1 {
				start := time.Now()
				serveHook(b, h, reqs[i])
				took := time.Since(start)
				l.mu.Lock()
				l.all = append(l.all, took)
				l.mu.Unlock()
			}
		})
	}
	wg.Wait()
	b.StopTimer()
	cancel()
	drain.Wait()
	l.report(b, "")
}

func benchStore(b *testing.B) *store.Store {
	b.Helper()
	s, err := store.Open(filepath.Join(b.TempDir(), "rouse.db"))
	check(b, err)
	b.Cleanup(func() { s.Close() })
	return s
}

// BenchmarkPollIngest is one poll's store work: read the cursor, evaluate
// against the stored snapshot, and commit. NotModified is a 304.
func BenchmarkPollIngest(b *testing.B) {
	for _, bc := range []struct {
		name string
		obs  []transition.Observation
	}{
		{"NotModified", nil},
		{"Unchanged", []transition.Observation{benchPR(b, 30, false)}},
		{"Changed", []transition.Observation{benchPR(b, 30, true), benchPR(b, 30, false)}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			ctx := context.Background()
			s := benchStore(b)
			_, _, err := s.InsertWatchWithBaseline(ctx, store.Watch{ID: "w", Subject: "github.pr:acme/app#7", Spec: json.RawMessage(`{}`),
				Origin: store.OriginAPI, Interval: time.Minute, NextPollAt: benchTime, CreatedAt: benchTime}, benchTime, nil)
			check(b, err)
			k, policy := benchPolicy(b, "github.pr")
			poll := func(i int) {
				stream := store.WatchStream("w")
				_, err := s.Cursor(ctx, stream)
				check(b, err)
				batch := store.Batch{Poll: "w", PollStarted: benchTime}
				if len(bc.obs) > 0 {
					batch.Updates = []store.Update{{Stream: stream, Subject: "github.pr:acme/app#7", WatchID: "w", Targets: []string{"bot"},
						Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
							return evaluateWatch(k, prev, bc.obs[i%len(bc.obs)], policy, benchTime)
						}}}
				}
				res, err := s.Apply(ctx, benchTime, batch)
				check(b, err)
				if want := len(bc.obs) > 1; !res.Active || (res.Transitions == 1) != want {
					b.Fatalf("apply = %+v, want a transition: %v", res, want)
				}
			}
			if len(bc.obs) > 0 {
				_, err := s.Apply(ctx, benchTime, store.Batch{Updates: []store.Update{{Stream: store.WatchStream("w"), Subject: "github.pr:acme/app#7", WatchID: "w",
					Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
						return evaluateWatch(k, prev, bc.obs[len(bc.obs)-1], policy, benchTime)
					}}}})
				check(b, err)
			}
			measure(b, poll)
		})
	}
}

// BenchmarkOutbox is one claim and its delivered mark out of a queue of b.N
// wakes over 50 subjects.
func BenchmarkOutbox(b *testing.B) {
	ctx := context.Background()
	s := benchStore(b)
	policy, err := api.Resolve(api.RouteDefaults())
	check(b, err)
	for i := 0; i < b.N; i += 50 {
		var batch store.Batch
		for j := range min(50, b.N-i) {
			subject := fmt.Sprintf("host-%d", j)
			batch.Updates = append(batch.Updates, store.Update{Stream: store.RouteStream("alerts", subject), Subject: subject, Route: "alerts", Targets: []string{"bot"},
				Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
					return transition.Evaluate(prev, transition.Observation{"seq": json.Number(fmt.Sprint(i))}, policy, benchTime)
				}})
		}
		_, err := s.Apply(ctx, benchTime.Add(time.Duration(i)*time.Millisecond), batch)
		check(b, err)
	}
	now := benchTime.Add(24 * time.Hour)
	measure(b, func(int) {
		c, err := s.Claim(ctx, "bot", now, false)
		check(b, err)
		if c == nil || len(c.Rows) != 1 {
			b.Fatalf("claim = %+v", c)
		}
		check(b, s.Delivered(ctx, c, now))
	})
}
