// Package daemon wires sources, the transition engine, the store and the
// outbox into the long-running `rouse serve` process.
package daemon

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/outbox"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// Options are the knobs that are not config: injected for tests and the CLI.
type Options struct {
	Version string
	Log     *slog.Logger
	Now     func() time.Time
	// Outbox retry backoff. Zero means the outbox defaults.
	BackoffBase, BackoffMax time.Duration
}

// Daemon is a configured rouse process.
type Daemon struct {
	cfg       Config
	opts      Options
	log       *slog.Logger
	now       func() time.Time
	store     *store.Store
	targets   map[string]*target.Target
	routes    map[string]*route
	fetcher   *source.Fetcher
	github    *source.GitHub
	token     string
	dedupeTTL time.Duration
	started   time.Time

	pollWake, outWake chan struct{}

	mu       sync.Mutex
	caches   map[string]*source.Cache // per watch, in memory
	inflight map[string]bool          // watches being polled
	polls    sync.WaitGroup

	httpLn, unixLn net.Listener
}

type route struct {
	cfg    RouteConfig
	route  *source.Route
	policy transition.Policy
}

// New validates cfg, opens the database and reconciles config-declared routes
// and watches into it.
func New(cfg Config, opts Options) (*Daemon, error) {
	if opts.Log == nil {
		opts.Log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}
	if cfg.DB == "" {
		cfg.DB = filepath.Join(Home(), "rouse.db")
	}
	cfg.DB, cfg.UnixSocket = expandHome(cfg.DB), expandHome(cfg.UnixSocket)
	if cfg.APITokenEnv == "" {
		cfg.APITokenEnv = "ROUSE_TOKEN"
	}
	if cfg.GitHubAPIURL == "" {
		cfg.GitHubAPIURL = "https://api.github.com"
	}
	d := &Daemon{
		cfg: cfg, opts: opts, log: opts.Log, now: opts.Now,
		targets:   map[string]*target.Target{},
		routes:    map[string]*route{},
		token:     os.Getenv(cfg.APITokenEnv),
		dedupeTTL: 24 * time.Hour,
		pollWake:  make(chan struct{}, 1),
		outWake:   make(chan struct{}, 1),
		caches:    map[string]*source.Cache{},
		inflight:  map[string]bool{},
	}
	// Each request is one small API page or document; 30s is far above
	// normal latency and keeps a hung upstream from stalling its watch.
	d.fetcher = &source.Fetcher{Client: &http.Client{Timeout: 30 * time.Second}, Now: d.now}
	d.github = &source.GitHub{BaseURL: cfg.GitHubAPIURL, Fetcher: d.fetcher, Token: &source.Token{}}
	if cfg.DedupeTTL != "" {
		ttl, err := time.ParseDuration(cfg.DedupeTTL)
		if err != nil || ttl <= 0 {
			return nil, fmt.Errorf("dedupe_ttl: want a positive duration, got %q", cfg.DedupeTTL)
		}
		d.dedupeTTL = ttl
	}
	for name, tc := range cfg.Targets {
		t, err := target.New(name, tc)
		if err != nil {
			return nil, fmt.Errorf("target %s: %w", name, err)
		}
		d.targets[name] = t
	}
	for _, rc := range cfg.Routes {
		if err := d.addRoute(rc); err != nil {
			return nil, fmt.Errorf("route %s: %w", rc.Name, err)
		}
	}

	var err error
	if d.store, err = store.Open(cfg.DB); err != nil {
		return nil, err
	}
	if err := d.reconcile(context.Background()); err != nil {
		d.store.Close()
		return nil, err
	}
	return d, nil
}

func (d *Daemon) addRoute(rc RouteConfig) error {
	if rc.Name == "" || d.routes[rc.Name] != nil {
		return errors.New("routes need unique names")
	}
	if len(rc.Targets) == 0 {
		return errors.New("targets are required")
	}
	for _, t := range rc.Targets {
		if d.targets[t] == nil {
			return fmt.Errorf("no target named %q", t)
		}
	}
	r, err := source.NewRoute(rc.RouteSpec)
	if err != nil {
		return err
	}
	policy, err := rc.Policy.Over(builtinDefaults(true, nil)).Policy()
	if err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	d.routes[rc.Name] = &route{cfg: rc, route: r, policy: policy}
	return nil
}

// reconcile makes the database match the config's routes and watches.
func (d *Daemon) reconcile(ctx context.Context) error {
	var names []string
	for name := range d.routes {
		names = append(names, name)
	}
	if err := d.store.SyncRoutes(ctx, names); err != nil {
		return err
	}
	var ids []string
	for _, spec := range d.cfg.Watches {
		if spec.ID == "" {
			return errors.New("config watches need an id")
		}
		if _, err := d.putWatch(ctx, spec, store.OriginConfig); err != nil {
			return fmt.Errorf("watch %s: %w", spec.ID, err)
		}
		ids = append(ids, spec.ID)
	}
	return d.store.PruneConfigWatches(ctx, ids)
}

// putWatch validates spec and stores it, due now.
func (d *Daemon) putWatch(ctx context.Context, spec api.WatchSpec, origin string) (api.Watch, error) {
	k, ok := kinds[spec.Kind]
	if !ok {
		return api.Watch{}, fmt.Errorf("unknown kind %q (want github.pr, github.issue, github.run or http.json)", spec.Kind)
	}
	subject, err := k.subject(spec)
	if err != nil {
		return api.Watch{}, err
	}
	if d.targets[spec.Target] == nil {
		return api.Watch{}, fmt.Errorf("no target named %q in config", spec.Target)
	}
	if _, err := d.watchPolicy(spec); err != nil {
		return api.Watch{}, fmt.Errorf("policy: %w", err)
	}
	interval := time.Minute
	if spec.Interval != "" {
		if interval, err = time.ParseDuration(spec.Interval); err != nil || interval <= 0 {
			return api.Watch{}, fmt.Errorf("interval: want a positive duration, got %q", spec.Interval)
		}
	}
	if spec.ID == "" {
		spec.ID = newID()
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return api.Watch{}, err
	}
	now := d.now()
	w := store.Watch{ID: spec.ID, Subject: subject, Spec: raw, Origin: origin, Interval: interval, NextPollAt: now, CreatedAt: now}
	if err := d.store.PutWatch(ctx, w); err != nil {
		return api.Watch{}, err
	}
	signal(d.pollWake)
	stored, err := d.store.Watch(ctx, spec.ID)
	if err != nil {
		return api.Watch{}, err
	}
	return toAPIWatch(stored), nil
}

func newID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return "w_" + hex.EncodeToString(b)
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Listen binds the Unix socket and, when configured, the TCP listener.
func (d *Daemon) Listen() error {
	if d.cfg.UnixSocket != "" {
		if conn, err := net.Dial("unix", d.cfg.UnixSocket); err == nil {
			conn.Close()
			return fmt.Errorf("another rouse is serving on %s", d.cfg.UnixSocket)
		}
		os.Remove(d.cfg.UnixSocket)
		if err := os.MkdirAll(filepath.Dir(d.cfg.UnixSocket), 0o700); err != nil {
			return err
		}
		ln, err := net.Listen("unix", d.cfg.UnixSocket)
		if err != nil {
			return err
		}
		if err := os.Chmod(d.cfg.UnixSocket, 0o600); err != nil {
			ln.Close()
			return err
		}
		d.unixLn = ln
	}
	if d.cfg.Listen != "" {
		ln, err := net.Listen("tcp", d.cfg.Listen)
		if err != nil {
			if d.unixLn != nil {
				d.unixLn.Close()
			}
			return err
		}
		d.httpLn = ln
	}
	return nil
}

// HTTPAddr is the bound TCP address, or "" without a TCP listener.
func (d *Daemon) HTTPAddr() string {
	if d.httpLn == nil {
		return ""
	}
	return d.httpLn.Addr().String()
}

// Serve runs the listeners, poller, outbox worker and pruner until ctx is
// done, then shuts down gracefully and closes the database.
func (d *Daemon) Serve(ctx context.Context) error {
	d.started = d.now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var servers []*http.Server
	errc := make(chan error, 2)
	serve := func(ln net.Listener, h http.Handler) {
		srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
		servers = append(servers, srv)
		go func() {
			if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
				errc <- err
			}
		}()
	}
	if d.unixLn != nil {
		serve(d.unixLn, d.handler(false))
	}
	if d.httpLn != nil {
		serve(d.httpLn, d.handler(true))
	}

	worker := &outbox.Worker{
		Store: d.store, Targets: d.targets, Now: d.now, Wake: d.outWake, Log: d.log,
		BackoffBase: cmp.Or(d.opts.BackoffBase, outbox.DefaultBackoffBase),
		BackoffMax:  cmp.Or(d.opts.BackoffMax, outbox.DefaultBackoffMax),
	}
	var loops sync.WaitGroup
	for _, loop := range []func(context.Context){d.pollLoop, worker.Run, d.pruneLoop} {
		loops.Add(1)
		go func() {
			defer loops.Done()
			loop(ctx)
		}()
	}
	d.log.Info("rouse serving", "version", d.opts.Version, "db", d.cfg.DB, "socket", d.cfg.UnixSocket, "listen", d.HTTPAddr(),
		"targets", len(d.targets), "routes", len(d.routes))

	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	cancel()
	shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	for _, srv := range servers {
		srv.Shutdown(shutdown)
	}
	loops.Wait()
	d.polls.Wait()
	if d.cfg.UnixSocket != "" {
		os.Remove(d.cfg.UnixSocket)
	}
	d.log.Info("rouse stopped")
	return errors.Join(err, d.store.Close())
}

// pollLoop starts polls as watches come due. Claiming a poll pushes its next
// due time out by one interval, so a crash mid-poll only delays it.
func (d *Daemon) pollLoop(ctx context.Context) {
	for {
		due, err := d.store.ClaimDuePolls(ctx, d.now())
		if err != nil && ctx.Err() == nil {
			d.log.Error("claim polls", "err", err)
		}
		for _, w := range due {
			d.mu.Lock()
			busy := d.inflight[w.ID]
			d.inflight[w.ID] = true
			d.mu.Unlock()
			if busy {
				continue
			}
			d.polls.Add(1)
			go d.poll(ctx, w)
		}
		// With nothing scheduled, sleep until a watch is added (pollWake).
		wait := time.Hour
		if at, ok, err := d.store.NextPollAt(ctx); err == nil && ok {
			wait = max(at.Sub(d.now()), 0) + time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-d.pollWake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (d *Daemon) poll(ctx context.Context, w store.Watch) {
	defer d.polls.Done()
	defer func() {
		d.mu.Lock()
		delete(d.inflight, w.ID)
		d.mu.Unlock()
	}()

	var spec api.WatchSpec
	if err := json.Unmarshal(w.Spec, &spec); err != nil {
		d.log.Error("watch spec", "watch", w.ID, "err", err)
		return
	}
	policy, err := d.watchPolicy(spec)
	if err != nil {
		d.recordPoll(ctx, w, d.now().Add(w.Interval), err)
		return
	}
	obs, changed, err := kinds[spec.Kind].poll(ctx, d, d.cache(w.ID), spec)
	now := d.now()
	next := now.Add(w.Interval)
	var limited *source.RateLimitError
	if errors.As(err, &limited) && limited.Until.After(next) {
		next = limited.Until
	}
	if err != nil || !changed {
		d.recordPoll(ctx, w, next, err)
		return
	}
	res, err := d.store.Apply(ctx, now, store.Batch{
		Updates: []store.Update{{
			Stream: store.WatchStream(w.ID), Subject: w.Subject, WatchID: w.ID,
			Targets: []string{spec.Target}, Args: spec.Args,
			Eval: func(prev transition.Snapshot) (transition.Snapshot, []transition.Transition) {
				return transition.Evaluate(prev, obs, policy, now)
			},
		}},
		Poll: w.ID, PollNext: next,
	})
	if err != nil {
		if ctx.Err() == nil {
			d.log.Error("apply poll", "watch", w.ID, "err", err)
		}
		return
	}
	if res.Transitions > 0 {
		d.log.Info("transition", "watch", w.ID, "subject", w.Subject)
		signal(d.outWake)
	}
}

func (d *Daemon) recordPoll(ctx context.Context, w store.Watch, next time.Time, pollErr error) {
	msg := ""
	if pollErr != nil {
		if ctx.Err() != nil {
			return
		}
		msg = pollErr.Error()
		d.log.Warn("poll failed", "watch", w.ID, "subject", w.Subject, "err", pollErr)
	}
	if err := d.store.RecordPoll(ctx, w.ID, d.now(), next, msg); err != nil && ctx.Err() == nil {
		d.log.Error("record poll", "watch", w.ID, "err", err)
	}
}

func (d *Daemon) cache(watchID string) *source.Cache {
	d.mu.Lock()
	defer d.mu.Unlock()
	c := d.caches[watchID]
	if c == nil {
		c = &source.Cache{}
		d.caches[watchID] = c
	}
	return c
}

// pruneLoop forgets webhook delivery IDs older than the dedupe TTL. Hourly
// is fine-grained enough for a TTL measured in hours.
func (d *Daemon) pruneLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		if _, err := d.store.PruneDeliveries(ctx, d.now().Add(-d.dedupeTTL)); err != nil && ctx.Err() == nil {
			d.log.Error("prune deliveries", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// targetNames lists configured targets, sorted.
func (d *Daemon) targetNames() []string {
	var names []string
	for name := range d.targets {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
