package daemon

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
)

// Taking a prefix off the allowlist must stop the API watches that already use
// it, the way narrowing a target's url_prefix does.
func TestRevokedInlinePrefixStopsExistingAPIWatches(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var status atomic.Value
	status.Store("a")
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":%q}`, status.Load())
	}))
	defer src.Close()
	var delivered atomic.Int32
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { delivered.Add(1) }))
	defer cb.Close()

	dir := t.TempDir()
	h := startIn(t, dir, fmt.Sprintf("inline_webhooks: {allowed_url_prefixes: [%q]}\n", cb.URL+"/public/"), quiet())
	h.watch(api.WatchSpec{
		Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Interval: "20ms",
		Webhook: &target.WebhookSpec{URL: cb.URL + "/public/ok"},
	})
	status.Store("b")
	// Stopping before the row is marked delivered would send it again.
	eventually(t, "a callback under the allowed prefix", func() bool {
		rows, _, err := h.client.OutboxPage(ctx, store.Delivered, api.Page{Limit: 1})
		return err == nil && len(rows) == 1
	})
	h.stop()

	h = startIn(t, dir, "inline_webhooks: {allowed_url_prefixes: []}\n", quiet())
	status.Store("c")
	var row api.OutboxRow
	eventually(t, "the callback after the revocation to be attempted", func() bool {
		rows, _, err := h.client.OutboxPage(ctx, "", api.Page{Limit: 1})
		if err != nil || len(rows) == 0 || rows[0].ID < 2 {
			return false
		}
		row = rows[0]
		return row.LastError != "" || row.Status == store.Delivered
	})
	if n := delivered.Load(); n != 1 || !strings.Contains(row.LastError, "allowed_url_prefixes") {
		t.Fatalf("a revoked inline prefix still got its callback: %d deliveries, row %+v", n, row)
	}
}

// Unwatching deletes the watch and keeps the wakes it queued. A refused wake
// must stay refused then, while one from a config watch, which may post
// anywhere, still arrives after its watch leaves the config. A wake whose watch
// was gone before events recorded origins is refused too, as nothing says it
// came from the config.
func TestInlineWakeKeepsItsPolicyAfterItsWatchIsGone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var status atomic.Value
	status.Store("a")
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":%q}`, status.Load())
	}))
	defer src.Close()
	var up atomic.Bool
	var revoked, configured atomic.Int32
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case !up.Load():
			w.WriteHeader(http.StatusServiceUnavailable)
		case r.URL.Path == "/config":
			configured.Add(1)
		default:
			revoked.Add(1)
		}
	}))
	defer cb.Close()
	rows := func(h *harness) map[string]store.OutboxRow {
		list, _, err := h.d.store.OutboxPage(ctx, "", store.Page{Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		byWatch := map[string]store.OutboxRow{}
		for _, r := range list {
			byWatch[r.WatchID] = r
		}
		return byWatch
	}

	dir := t.TempDir()
	h := startIn(t, dir, fmt.Sprintf(`
inline_webhooks: {allowed_url_prefixes: [%q]}
watches:
  - {id: cfg, kind: http.json, ref: %q, fields: {status: status}, interval: 20ms, webhook: {url: %q}}
`, cb.URL+"/public/", src.URL, cb.URL+"/config"), quiet())
	inline := api.WatchSpec{
		Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Interval: "20ms",
		Webhook: &target.WebhookSpec{URL: cb.URL + "/public/ok"},
	}
	id, unknown := h.watch(inline).ID, h.watch(inline).ID
	eventually(t, "the config watch's baseline", func() bool { return !h.get("cfg").LastPollAt.IsZero() })
	status.Store("b")
	eventually(t, "every wake to fail once", func() bool {
		r := rows(h)
		return r[id].Attempts > 0 && r[unknown].Attempts > 0 && r["cfg"].Attempts > 0
	})
	h.stop()
	// What the upgrade leaves of a watch unwatched before it.
	db, err := sql.Open("sqlite", filepath.Join(dir, "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`UPDATE events SET watch_origin = '' WHERE watch_id = ?`, `DELETE FROM watches WHERE id = ?`} {
		if _, err := db.Exec(q, unknown); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()

	h = startIn(t, dir, "inline_webhooks: {allowed_url_prefixes: []}\n", quiet())
	eventually(t, "both API wakes to be attempted again", func() bool {
		r := rows(h)
		refused := func(id string) bool { return strings.Contains(r[id].LastError, "allowed_url_prefixes") }
		return refused(id) && (refused(unknown) || r[unknown].Attempts > 3)
	})
	if err := h.client.DeleteWatch(ctx, id); err != nil {
		t.Fatal(err)
	}
	before := rows(h)
	up.Store(true)
	for name, watch := range map[string]string{"unwatched": id, "of unknown origin": unknown} {
		eventually(t, "two more attempts at the wake "+name, func() bool {
			r := rows(h)[watch]
			return r.Attempts >= before[watch].Attempts+2 || r.Status != store.Pending && r.Status != store.Delivering
		})
		if r := rows(h)[watch]; !strings.Contains(r.LastError, "allowed_url_prefixes") {
			t.Errorf("the refused wake %s went to the revoked URL: row %+v", name, r)
		}
	}
	if n := revoked.Load(); n != 0 {
		t.Errorf("the revoked URL got %d deliveries, want none", n)
	}
	eventually(t, "the wake of the removed config watch", func() bool { return configured.Load() == 1 })
}

func TestExternalRefRejectsControlCharacters(t *testing.T) {
	t.Parallel()
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	for _, ref := range []string{"job\x1b", "job\x7f", "job\u009b2J"} {
		_, err := h.client.AddWatch(context.Background(), api.WatchSpec{
			Kind: "http.json", Ref: "http://127.0.0.1:1/x", Fields: map[string]string{"s": "s"}, Target: "a", ExternalRef: ref,
		}, api.AddWatchOptions{NoVerify: true})
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
			t.Errorf("external_ref %q: err = %v, want 400", ref, err)
		}
	}
}

// One endpoint with a nonsense reset time must not take down the watch list.
func TestFarFutureTimesNeverBreakTheWatchList(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", "1797897600000") // epoch milliseconds
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer src.Close()
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	id := h.watchNoVerify(api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"s": "s"}, Target: "a"}).ID
	eventually(t, "the rate-limited poll", func() bool {
		w, err := h.d.store.Watch(ctx, id)
		return err == nil && w.LastError != ""
	})
	if ws, err := h.client.WatchesFiltered(ctx, api.WatchListOptions{}); err != nil || len(ws) != 1 {
		t.Errorf("after a reset in the year 58943 the list shows %d watches (err %v), want 1", len(ws), err)
	}

	// 9999-12-31T23:59:59-01:00 is in the year 10000 in UTC, which JSON cannot carry.
	_, err := h.client.AddWatch(ctx, api.WatchSpec{
		Kind: "http.json", Ref: src.URL, Fields: map[string]string{"s": "s"}, Target: "a", ExpiresAt: "9999-12-31T23:59:59-01:00",
	}, api.AddWatchOptions{NoVerify: true})
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
		t.Errorf("expires_at in the year 10000 UTC: err = %v, want 400", err)
	}
}

// The store keeps intervals in milliseconds, so a shorter one is stored as 0
// and the watch is due again the moment it is claimed.
func TestIntervalBelowTheStoredResolutionIsRejected(t *testing.T) {
	t.Parallel()
	var polls atomic.Int32
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.Add(1)
		io.WriteString(w, `{"s":1}`)
	}))
	defer src.Close()
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	_, err := h.client.AddWatch(context.Background(), api.WatchSpec{
		Kind: "http.json", Ref: src.URL, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1ns",
	}, api.AddWatchOptions{NoVerify: true})
	if err == nil {
		eventually(t, "polls", func() bool { return polls.Load() >= 20 })
		t.Fatal("interval 1ns accepted: the watch polls its source back to back")
	}
}

// Linux caps one argument or environment string at 128 KiB. A longer summary
// would make every attempt to run the target fail, so a sender who controls a
// field's text could suppress the wake.
func TestHugeFieldStillWakesAnExecTarget(t *testing.T) {
	t.Parallel()
	h := start(t, `
targets:
  a: {type: exec, command: ["true", "{{.Summary}}"]}
routes:
  - {name: alerts, auth: {type: none}, subject: s, fields: {message: message}, targets: [a]}
`)
	for _, fill := range []string{"x", "y"} {
		if code, out := h.post("/hooks/alerts", http.Header{}, `{"message":"`+strings.Repeat(fill, 200<<10)+`"}`); code != http.StatusAccepted {
			t.Fatalf("post: %d %v", code, out)
		}
	}
	var row api.OutboxRow
	eventually(t, "the second wake to be attempted", func() bool {
		rows, _, err := h.client.OutboxPage(context.Background(), "", api.Page{Limit: 1})
		if err != nil || len(rows) == 0 || rows[0].ID != 2 {
			return false
		}
		row = rows[0]
		return row.LastError != "" || row.Status == store.Delivered
	})
	if row.Status != store.Delivered {
		t.Fatalf("a 200 KiB field suppressed the wake: %s", row.LastError)
	}
}

type pipeListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *pipeListener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

// servePipe serves d inside a synctest bubble, where no real socket works, and
// returns the client's end of one connection to its HTTP listener.
func servePipe(t *testing.T, d *Daemon) net.Conn {
	ln := &pipeListener{conns: make(chan net.Conn), done: make(chan struct{})}
	d.httpLn = ln
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- d.Serve(ctx) }()
	client, server := net.Pipe()
	t.Cleanup(func() {
		client.Close()
		cancel()
		if err := <-served; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	ln.conns <- server
	return client
}

// A client that never reads its response must not hold a connection and its
// goroutine for as long as it likes. No credentials are needed to try.
func TestStalledReaderIsDisconnected(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.UnixSocket = ""
	synctest.Test(t, func(t *testing.T) {
		d, err := New(cfg, quiet())
		if err != nil {
			t.Fatal(err)
		}
		client := servePipe(t, d)
		io.WriteString(client, "GET /healthz HTTP/1.1\r\nHost: rouse\r\n\r\n")
		time.Sleep(time.Hour)
		if n, err := client.Read(make([]byte, 64)); err != io.EOF {
			t.Errorf("an hour later the server still holds the stalled connection open: read %d bytes, err %v", n, err)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Verifying a pull request takes several requests, each of which may be slow.
// The client must still learn the ID of the watch it added, or it adds another.
// Once the answer is ready, a client that does not read it is disconnected.
func TestSlowRegistrationStillAnswers(t *testing.T) {
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) { p.HeadSHA = "abc" })
	t.Setenv("GITHUB_TOKEN", "test-token")
	cfg := testConfig(t)
	cfg.UnixSocket = ""
	t.Setenv("ROUSE_TOKEN", "tok")
	for name, stalled := range map[string]bool{"reader": false, "stalled reader": true} {
		t.Run(name, func(t *testing.T) {
			cfg.DB = filepath.Join(t.TempDir(), "rouse.db")
			synctest.Test(t, func(t *testing.T) {
				d, err := New(cfg, quiet())
				if err != nil {
					t.Fatal(err)
				}
				d.fetcher.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
					time.Sleep(20 * time.Second)
					rec := httptest.NewRecorder()
					gh.Config.Handler.ServeHTTP(rec, r)
					return rec.Result(), nil
				})
				client := servePipe(t, d)
				began := time.Now()
				body := `{"kind":"github.pr","ref":"acme/app#7","target":"a","interval":"24h"}`
				fmt.Fprintf(client, "POST /api/v1/watches HTTP/1.1\r\nHost: rouse\r\nAuthorization: Bearer tok\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
				if stalled {
					time.Sleep(time.Hour)
					if n, err := client.Read(make([]byte, 64)); err != io.EOF {
						t.Errorf("an hour later the server still holds the stalled connection open: read %d bytes, err %v", n, err)
					}
					return
				}
				resp, err := http.ReadResponse(bufio.NewReader(client), nil)
				if err != nil {
					ws, _ := d.store.WatchesFiltered(context.Background(), "", "")
					t.Fatalf("no answer after %s, with %d watch stored: %v", time.Since(began), len(ws), err)
				}
				var w api.Watch
				if err := json.NewDecoder(resp.Body).Decode(&w); err != nil || resp.StatusCode != http.StatusCreated || w.ID == "" {
					t.Fatalf("status %d, watch %+v, err %v; want 201 with its ID", resp.StatusCode, w, err)
				}
				if took := time.Since(began); took <= 30*time.Second {
					t.Fatalf("registration took %s, too fast to outlast the write timeout", took)
				}
			})
		})
	}
}
