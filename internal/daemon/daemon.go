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
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/outbox"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

type Options struct {
	Version string
	Log     *slog.Logger
	Now     func() time.Time
	// Outbox retry backoff. Zero means the outbox defaults.
	BackoffBase, BackoffMax time.Duration
}

type Daemon struct {
	cfg           Config
	opts          Options
	log           *slog.Logger
	now           func() time.Time
	store         *store.Store
	lock          *os.File
	targets       map[string]*target.Target
	routes        map[string]*route
	configHeaders map[string]map[string]string
	fetcher       *source.Fetcher
	github        *source.GitHub
	token         string
	dedupeTTL     time.Duration
	started       time.Time

	pollWake chan struct{}
	outbox   *outbox.Worker

	mu      sync.Mutex
	pollers map[string]*poller
	polls   sync.WaitGroup

	httpLn, unixLn net.Listener
}

// poller is a watch's in-memory poll state. It goes when the watch completes
// or is deleted.
type poller struct {
	spec    api.WatchSpec
	kind    kind
	policy  transition.Policy
	ready   bool
	cache   *source.Cache
	polling bool
	rerun   bool
}

type preparedWatch struct {
	watch  store.Watch
	spec   api.WatchSpec
	kind   kind
	policy transition.Policy
}

type route struct {
	cfg    RouteConfig
	route  *source.Route
	policy transition.Policy
}

// New validates the whole of cfg, takes the database's lock, and only then
// reconciles config-declared routes and watches into it, in one transaction.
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
		targets:       map[string]*target.Target{},
		routes:        map[string]*route{},
		configHeaders: map[string]map[string]string{},
		token:         os.Getenv(cfg.APITokenEnv),
		dedupeTTL:     24 * time.Hour,
		pollWake:      make(chan struct{}, 1),
		pollers:       map[string]*poller{},
	}
	// A request must finish well inside the default 60s poll interval.
	d.fetcher = source.NewFetcher(30*time.Second, d.now)
	d.github = &source.GitHub{BaseURL: cfg.GitHubAPIURL, Fetcher: d.fetcher, Token: &source.Token{Now: d.fetcher.Now}}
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
	for name, ps := range cfg.Defaults {
		k, ok := kinds[name]
		if !ok {
			return nil, fmt.Errorf("defaults: unknown kind %q (want %s)", name, kindNames())
		}
		if _, err := api.Resolve(k.defaultPolicy(), ps); err != nil {
			return nil, fmt.Errorf("defaults.%s: %w", name, err)
		}
	}
	var routeNames []string
	for _, rc := range cfg.Routes {
		if err := d.addRoute(rc); err != nil {
			return nil, fmt.Errorf("route %s: %w", rc.Name, err)
		}
		routeNames = append(routeNames, rc.Name)
	}
	watches, prepared, err := d.configWatches()
	if err != nil {
		return nil, err
	}

	if d.lock, err = lockDB(cfg.DB); err != nil {
		return nil, err
	}
	if d.store, err = store.Open(cfg.DB); err != nil {
		d.lock.Close()
		return nil, err
	}
	if err := d.store.Reconcile(context.Background(), routeNames, watches, d.now()); err != nil {
		d.Close()
		return nil, err
	}
	if err := d.store.ResetOrphanedDeliveries(context.Background(), d.now()); err != nil {
		d.Close()
		return nil, err
	}
	d.outbox = &outbox.Worker{
		Store: d.store, Targets: d.targets, Now: d.now, Log: d.log,
		BackoffBase: cmp.Or(d.opts.BackoffBase, outbox.DefaultBackoffBase),
		BackoffMax:  cmp.Or(d.opts.BackoffMax, outbox.DefaultBackoffMax),
	}
	if err := d.initPollers(context.Background(), prepared); err != nil {
		d.Close()
		return nil, err
	}
	return d, nil
}

// lockDB takes an exclusive lock beside the database, so a second daemon on
// it fails before it changes anything the first one serves. The lock sits
// beside the database's real path, so a daemon that reaches the database
// through a symlink finds it too.
func lockDB(db string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(db), 0o700); err != nil {
		return nil, err
	}
	path, err := realPath(db)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("another rouse is using %s", db)
	}
	return f, nil
}

// realPath resolves the symlinks in path, also a last one that points at a
// database not created yet, so every path to one database names the same
// file before the database exists.
func realPath(path string) (string, error) {
	seen := map[string]bool{}
	for {
		dir, err := filepath.EvalSymlinks(filepath.Dir(path))
		if err != nil {
			return "", err
		}
		path = filepath.Join(dir, filepath.Base(path))
		info, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) || err == nil && info.Mode()&fs.ModeSymlink == 0 {
			return path, nil
		}
		if err != nil {
			return "", err
		}
		if seen[path] {
			return "", fmt.Errorf("%s: symlink loop", path)
		}
		seen[path] = true
		link, err := os.Readlink(path)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(link) {
			link = filepath.Join(dir, link)
		}
		path = link
	}
}

// Close releases the database and its lock. Serve closes on its way out.
func (d *Daemon) Close() error {
	err := d.store.Close()
	d.lock.Close()
	return err
}

func (d *Daemon) addRoute(rc RouteConfig) error {
	if rc.Name == "" || d.routes[rc.Name] != nil {
		return errors.New("routes need unique names")
	}
	if len(rc.Targets) == 0 {
		return errors.New("targets are required")
	}
	for _, name := range rc.Targets {
		t := d.targets[name]
		if t == nil {
			return fmt.Errorf("no target named %q", name)
		}
		if err := t.ValidateArgs(rc.Args); err != nil {
			return fmt.Errorf("args: %w", err)
		}
	}
	r, err := source.NewRoute(rc.RouteSpec)
	if err != nil {
		return err
	}
	if r.Open() && !loopback(d.cfg.Listen) {
		return fmt.Errorf("auth none needs a loopback listen address, got %q", d.cfg.Listen)
	}
	policy, err := api.Resolve(api.RouteDefaults(), rc.Policy)
	if err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	d.routes[rc.Name] = &route{cfg: rc, route: r, policy: policy}
	return nil
}

// loopback reports whether a TCP listen address only accepts local
// connections. No address means no TCP listener at all.
func loopback(addr string) bool {
	if addr == "" {
		return true
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

func (d *Daemon) configWatches() ([]store.Watch, map[string]preparedWatch, error) {
	var out []store.Watch
	prepared := make(map[string]preparedWatch, len(d.cfg.Watches))
	seen := map[string]bool{}
	for _, spec := range d.cfg.Watches {
		if spec.ID == "" {
			return nil, nil, errors.New("config watches need an id")
		}
		if seen[spec.ID] {
			return nil, nil, fmt.Errorf("watch %s: duplicate id", spec.ID)
		}
		seen[spec.ID] = true
		pw, err := d.prepareWatch(spec)
		if err != nil {
			return nil, nil, fmt.Errorf("watch %s: %w", spec.ID, err)
		}
		if len(spec.Headers) > 0 {
			resolved := make(map[string]string, len(spec.Headers))
			for name, v := range spec.Headers {
				val, err := target.ExpandEnv(v)
				if err != nil {
					return nil, nil, fmt.Errorf("watch %s: header %s: %w", spec.ID, name, err)
				}
				resolved[name] = val
			}
			d.configHeaders[spec.ID] = resolved
		}
		prepared[spec.ID] = pw
		out = append(out, pw.watch)
	}
	return out, prepared, nil
}

func (d *Daemon) initPollers(ctx context.Context, prepared map[string]preparedWatch) error {
	watches, err := d.store.Watches(ctx)
	if err != nil {
		return err
	}
	for _, w := range watches {
		if w.Status != store.Active {
			continue
		}
		if pw, ok := prepared[w.ID]; ok {
			spec := pw.spec
			if w.Origin == store.OriginConfig {
				spec.Headers = d.configHeaders[w.ID]
			}
			d.pollers[w.ID] = &poller{spec: spec, kind: pw.kind, policy: pw.policy, ready: true}
			continue
		}
		var spec api.WatchSpec
		if err := json.Unmarshal(w.Spec, &spec); err != nil {
			d.log.Warn("load persisted watch", "watch", w.ID, "err", err)
			continue
		}
		k, ok := kinds[spec.Kind]
		if !ok {
			d.log.Warn("load persisted watch", "watch", w.ID, "err", "unknown kind "+spec.Kind)
			continue
		}
		policy, err := d.watchPolicy(spec)
		if err != nil {
			d.log.Warn("load persisted watch", "watch", w.ID, "err", err)
			continue
		}
		d.pollers[w.ID] = &poller{spec: spec, kind: k, policy: policy, ready: true}
	}
	return nil
}

func (d *Daemon) prepareWatch(spec api.WatchSpec) (preparedWatch, error) {
	k, ok := kinds[spec.Kind]
	if !ok {
		return preparedWatch{}, fmt.Errorf("unknown kind %q (want %s)", spec.Kind, kindNames())
	}
	subject, err := k.subject(spec)
	if err != nil {
		return preparedWatch{}, err
	}
	t := d.targets[spec.Target]
	if t == nil {
		return preparedWatch{}, fmt.Errorf("no target named %q in config", spec.Target)
	}
	if err := t.ValidateArgs(spec.Args); err != nil {
		return preparedWatch{}, err
	}
	policy, err := d.watchPolicy(spec)
	if err != nil {
		return preparedWatch{}, fmt.Errorf("policy: %w", err)
	}
	interval := api.DefaultInterval
	if spec.Interval != "" {
		if interval, err = time.ParseDuration(spec.Interval); err != nil || interval <= 0 {
			return preparedWatch{}, fmt.Errorf("interval: want a positive duration, got %q", spec.Interval)
		}
	}
	var raw json.RawMessage
	if spec.ID != "" {
		if raw, err = json.Marshal(spec); err != nil {
			return preparedWatch{}, err
		}
	}
	return preparedWatch{
		watch:  store.Watch{ID: spec.ID, Subject: subject, Spec: raw, Interval: interval},
		spec:   spec,
		kind:   k,
		policy: policy,
	}, nil
}

// insertWatch stores prepared as an API watch under a fresh ID, due now.
func (d *Daemon) insertWatch(ctx context.Context, prepared preparedWatch) (api.Watch, error) {
	now := d.now()
	spec, w := prepared.spec, prepared.watch
	w.Origin, w.NextPollAt, w.CreatedAt = store.OriginAPI, now, now
	// A second collision of 128 random bits is not a real event, so two tries
	// are enough and a failure is loud.
	for range 2 {
		spec.ID = newID()
		raw, err := json.Marshal(spec)
		if err != nil {
			return api.Watch{}, err
		}
		w.ID, w.Spec = spec.ID, raw
		ok, err := d.store.InsertWatch(ctx, w)
		if err != nil {
			return api.Watch{}, err
		}
		if ok {
			d.mu.Lock()
			d.pollers[w.ID] = &poller{spec: spec, kind: prepared.kind, policy: prepared.policy, ready: true}
			d.mu.Unlock()
			signal(d.pollWake)
			stored, err := d.store.Watch(ctx, w.ID)
			if err != nil {
				return api.Watch{}, err
			}
			return d.toAPIWatch(stored)
		}
	}
	return api.Watch{}, errors.New("watch id collision, try again")
}

func newID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return "w_" + hex.EncodeToString(b)
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (d *Daemon) Listen() error {
	if d.cfg.UnixSocket != "" {
		if err := removeStaleSocket(d.cfg.UnixSocket); err != nil {
			return err
		}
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

// removeStaleSocket removes a socket left by a daemon that is gone. It
// never removes another kind of file.
func removeStaleSocket(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.Mode().Type() != fs.ModeSocket {
		return fmt.Errorf("unix_socket %s exists and is not a socket", path)
	}
	if conn, err := net.Dial("unix", path); err == nil {
		conn.Close()
		return fmt.Errorf("another rouse is serving on %s", path)
	}
	return os.Remove(path)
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
		// GitHub abandons a webhook delivery after 10 seconds, so a request
		// still arriving after that has no sender waiting on it.
		srv := &http.Server{Handler: h, ReadTimeout: 10 * time.Second}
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

	var loops sync.WaitGroup
	for _, loop := range []func(context.Context){d.pollLoop, d.outbox.Run, d.pruneLoop} {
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
	d.log.Info("rouse stopped")
	return errors.Join(err, d.Close())
}

func (d *Daemon) pollLoop(ctx context.Context) {
	for {
		due, err := d.store.ClaimDuePolls(ctx, d.now())
		if err != nil && ctx.Err() == nil {
			d.log.Error("claim polls", "err", err)
		}
		for _, w := range due {
			d.mu.Lock()
			p := d.pollers[w.ID]
			if p == nil {
				p = &poller{}
				d.pollers[w.ID] = p
			}
			start := !p.polling
			p.polling, p.rerun = true, p.rerun || !start
			d.mu.Unlock()
			if start {
				d.polls.Add(1)
				go d.poll(ctx, w, p)
			}
		}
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

// poll polls w, and again right away if it came due while polling (a fold
// nudged it), unless the upstream asked to wait.
func (d *Daemon) poll(ctx context.Context, w store.Watch, p *poller) {
	defer d.polls.Done()
	for {
		again := d.pollOnce(ctx, w, p)
		d.mu.Lock()
		rerun := p.rerun && again && ctx.Err() == nil
		p.polling, p.rerun = rerun, false
		d.mu.Unlock()
		if !rerun {
			return
		}
	}
}

// pollOnce reports whether the watch may poll again now: it is still active
// and not rate limited.
func (d *Daemon) pollOnce(ctx context.Context, w store.Watch, p *poller) bool {
	started := d.now()
	if !p.ready {
		var spec api.WatchSpec
		if err := json.Unmarshal(w.Spec, &spec); err != nil {
			d.recordPoll(ctx, w, started, time.Time{}, err)
			return false
		}
		k, ok := kinds[spec.Kind]
		if !ok {
			d.recordPoll(ctx, w, started, time.Time{}, errors.New("unknown kind "+spec.Kind))
			return false
		}
		policy, err := d.watchPolicy(spec)
		if err != nil {
			d.recordPoll(ctx, w, started, time.Time{}, err)
			return false
		}
		if w.Origin == store.OriginConfig {
			spec.Headers = d.configHeaders[w.ID]
		}
		p.spec, p.kind, p.policy, p.ready = spec, k, policy, true
	}
	spec, k, policy := p.spec, p.kind, p.policy
	cache := p.cache.Next()
	obs, changed, err := k.poll(ctx, d, cache, spec)
	if err != nil {
		var limited *source.RateLimitError
		var after time.Time
		if errors.As(err, &limited) {
			after = limited.Until
		}
		d.recordPoll(ctx, w, started, after, err)
		return after.IsZero()
	}
	batch := store.Batch{Poll: w.ID}
	if changed {
		batch.Updates = []store.Update{{
			Stream: store.WatchStream(w.ID), Subject: w.Subject, WatchID: w.ID,
			Targets: []string{spec.Target}, Args: spec.Args,
			Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				next := obs
				if k.derive != nil {
					next = k.derive(prev.Fields, obs, policy)
				}
				return transition.Evaluate(prev, next, policy, started)
			},
		}}
	}
	res, err := d.store.Apply(ctx, started, batch)
	if err != nil {
		if ctx.Err() == nil {
			d.log.Error("apply poll", "watch", w.ID, "err", err)
		}
		return false
	}
	d.mu.Lock()
	if res.Active {
		cache.Seal()
		p.cache = cache
	} else if d.pollers[w.ID] == p {
		delete(d.pollers, w.ID)
	}
	d.mu.Unlock()
	if res.Transitions > 0 {
		d.log.Info("transition", "watch", w.ID, "subject", w.Subject)
		d.outbox.Notify()
	}
	return res.Active
}

func (d *Daemon) recordPoll(ctx context.Context, w store.Watch, started, after time.Time, pollErr error) {
	if ctx.Err() != nil {
		return
	}
	d.log.Warn("poll failed", "watch", w.ID, "subject", w.Subject, "err", pollErr)
	if err := d.store.RecordPoll(ctx, w.ID, started, after, pollErr.Error()); err != nil && ctx.Err() == nil {
		d.log.Error("record poll", "watch", w.ID, "err", err)
	}
}

// pruneLoop forgets webhook delivery IDs older than the dedupe TTL, hourly.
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

func (d *Daemon) targetNames() []string {
	var names []string
	for name := range d.targets {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
