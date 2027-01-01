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
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/outbox"
	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/trace"
	"github.com/chhoumann/rouse/internal/transition"
)

// What the config leaves out.
const (
	// A source that fails this often in a row is down rather than flaky.
	defaultOutageFailures = 5
	defaultPollBackoffMax = time.Hour
	defaultPruneInterval  = time.Hour
	// GitHub abandons a webhook delivery after 10 seconds, so one still arriving
	// after that has no sender waiting on it.
	defaultHookReadTimeout = 10 * time.Second
)

type Options struct {
	Version string
	Log     *slog.Logger
	// Spans receives one JSON line per hop of every wake. Nil means stderr.
	Spans io.Writer
	Now   func() time.Time
	// Outbox retry backoff. Zero means the outbox defaults.
	BackoffBase, BackoffMax time.Duration
}

type Daemon struct {
	cfg                   Config
	opts                  Options
	log                   *slog.Logger
	spans                 *trace.Logger
	now                   func() time.Time
	store                 *store.Store
	lock                  *os.File
	targets               map[string]*target.Target
	inlineWebhookPrefixes []string
	routes                map[string]*route
	configHeaders         map[string]map[string]string
	fetcher               *source.Fetcher
	github                *source.GitHub
	kinds                 map[string]Kind
	tokens                *tokenRegistry
	dedupeTTL             time.Duration // 0 remembers for good
	retention             time.Duration // 0 keeps for good
	pruneInterval         time.Duration
	outageAfter           api.OutageAfter
	pollBackoffMax        time.Duration
	hookReadTimeout       time.Duration
	shutdownTimeout       time.Duration // 0 waits
	started               time.Time

	pollWake chan struct{}
	outbox   *outbox.Worker

	mu      sync.Mutex
	pollers map[string]*poller
	stopCtx context.Context
	polls   sync.WaitGroup

	httpLn, unixLn net.Listener
}

// poller is a watch's in-memory poll state. It goes when the watch completes
// or is deleted. spec, kind, policy, ready, and cache belong exclusively to
// the watch's active poll goroutine (serialized by polling).
type poller struct {
	spec    api.WatchSpec
	kind    Kind
	policy  transition.Policy
	ready   bool
	cache   *source.Cache
	polling bool
	rerun   bool
	retired bool // the watch went during a poll, so the poller goes with that poll
}

type route struct {
	cfg    RouteConfig
	route  *source.Route
	policy transition.Policy
}

// positiveDuration parses the config key name, which is fallback when omitted.
func positiveDuration(name, raw string, fallback time.Duration) (time.Duration, error) {
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s: want a positive duration, got %q", name, raw)
	}
	return d, nil
}

func parseRetention(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "off") {
		return 0, nil
	}
	if strings.HasPrefix(s, "-") {
		return 0, fmt.Errorf("retention: want a non-negative duration (e.g. 30d, 720h) or off, got %q", raw)
	}
	if daysStr, ok := strings.CutSuffix(s, "d"); ok && daysStr != "" {
		days, err := strconv.ParseInt(daysStr, 10, 64)
		if err != nil || days < 0 || days > math.MaxInt64/int64(24*time.Hour) {
			return 0, fmt.Errorf("retention: want a non-negative duration (e.g. 30d, 720h) or off, got %q", raw)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("retention: want a non-negative duration (e.g. 30d, 720h) or off, got %q", raw)
	}
	return d, nil
}

// New validates the whole of cfg, takes the database's lock, and only then
// reconciles config-declared routes and watches into it, in one transaction.
func New(cfg Config, opts Options) (*Daemon, error) {
	if opts.Log == nil {
		opts.Log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	if opts.Spans == nil {
		opts.Spans = os.Stderr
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
	tokens, err := newTokenRegistry(cfg.APITokenEnv, cfg.APITokens)
	if err != nil {
		return nil, err
	}
	d := &Daemon{
		cfg: cfg, opts: opts, log: opts.Log, spans: trace.NewLogger(opts.Spans), now: opts.Now,
		targets:       map[string]*target.Target{},
		routes:        map[string]*route{},
		configHeaders: map[string]map[string]string{},
		tokens:        tokens,
		outageAfter:   api.OutageAfter{Failures: defaultOutageFailures},
		pollWake:      make(chan struct{}, 1),
		pollers:       map[string]*poller{},
	}
	d.fetcher = source.NewFetcher(d.now)
	d.github = &source.GitHub{
		BaseURL:     cfg.GitHubAPIURL,
		Fetcher:     d.fetcher,
		Token:       &source.Token{},
		Log:         d.log,
		OnRateLimit: d.logRateLimitTransition,
	}
	d.kinds = newKinds(d.github, d.fetcher)
	for _, limit := range []struct {
		name  string
		value *int64
	}{{"max_body_bytes", cfg.MaxBodyBytes}, {"max_db_bytes", cfg.MaxDBBytes}} {
		if limit.value != nil && *limit.value < 1 {
			return nil, fmt.Errorf("%s: want a positive number, got %d", limit.name, *limit.value)
		}
	}
	if cfg.MaxBodyBytes != nil {
		d.fetcher.MaxBody = *cfg.MaxBodyBytes
	}
	if cfg.OutageAfter != nil {
		d.outageAfter = *cfg.OutageAfter
	}
	retention, err := parseRetention(cfg.Retention)
	if err != nil {
		return nil, err
	}
	d.retention = retention
	if d.dedupeTTL, err = positiveDuration("dedupe_ttl", cfg.DedupeTTL, 0); err != nil {
		return nil, err
	}
	// Nothing outlives its time by longer than that time.
	sweep := defaultPruneInterval
	for _, window := range []time.Duration{d.dedupeTTL, d.retention} {
		if window > 0 {
			sweep = min(sweep, window)
		}
	}
	if d.pruneInterval, err = positiveDuration("prune_interval", cfg.PruneInterval, sweep); err != nil {
		return nil, err
	}
	if d.pollBackoffMax, err = positiveDuration("poll_backoff_max", cfg.PollBackoffMax, defaultPollBackoffMax); err != nil {
		return nil, err
	}
	if d.hookReadTimeout, err = positiveDuration("hook_read_timeout", cfg.HookReadTimeout, defaultHookReadTimeout); err != nil {
		return nil, err
	}
	if d.shutdownTimeout, err = positiveDuration("shutdown_timeout", cfg.ShutdownTimeout, 0); err != nil {
		return nil, err
	}
	for name, tc := range cfg.Targets {
		if name == target.InlineWebhookName {
			return nil, fmt.Errorf("target %s: target name %q is reserved", name, target.InlineWebhookName)
		}
		t, err := target.New(name, tc)
		if err != nil {
			return nil, fmt.Errorf("target %s: %w", name, err)
		}
		d.targets[name] = t
	}
	for i, rawPrefix := range cfg.InlineWebhooks.AllowedURLPrefixes {
		expanded, err := target.ExpandEnv(rawPrefix)
		if err != nil {
			return nil, fmt.Errorf("inline_webhooks.allowed_url_prefixes[%d]: %w", i, err)
		}
		norm, err := target.ValidateURLPrefix(expanded)
		if err != nil {
			return nil, fmt.Errorf("inline_webhooks.allowed_url_prefixes[%d]: %w", i, err)
		}
		d.inlineWebhookPrefixes = append(d.inlineWebhookPrefixes, norm)
	}
	inline, err := target.NewDelivery(cfg.InlineWebhooks.DeliveryConfig)
	if err != nil {
		return nil, fmt.Errorf("inline_webhooks: %w", err)
	}
	for name, ps := range cfg.Defaults {
		k, ok := d.kinds[name]
		if !ok {
			return nil, fmt.Errorf("defaults: unknown kind %q (want %s)", name, d.kindNames())
		}
		if _, err := api.Resolve(k.Defaults(), ps); err != nil {
			return nil, fmt.Errorf("defaults.%s: %w", name, err)
		}
	}
	var routes []store.Route
	for _, rc := range cfg.Routes {
		if err := d.addRoute(rc); err != nil {
			return nil, fmt.Errorf("route %s: %w", rc.Name, err)
		}
		routes = append(routes, store.Route{Name: rc.Name, Fold: rc.Fold})
	}
	watches, err := d.configWatches()
	if err != nil {
		return nil, err
	}

	if d.lock, err = lockDB(cfg.DB); err != nil {
		return nil, err
	}
	if d.store, err = store.Open(cfg.DB); err != nil {
		unlock(d.lock)
		return nil, err
	}
	d.store.SetNow(d.now)
	d.store.Unfold = d.routeUpdate
	if err := d.store.Reconcile(context.Background(), routes, watches, d.now()); err != nil {
		d.Close()
		return nil, err
	}
	if err := d.store.ResetOrphanedDeliveries(context.Background(), d.now()); err != nil {
		d.Close()
		return nil, err
	}
	d.outbox = &outbox.Worker{
		Store: d.store, Targets: d.targets, Inline: inline, CheckInline: d.checkInline, Drop: d.dropGone, Now: d.now, Log: d.log, Spans: d.spans,
		BackoffBase: d.opts.BackoffBase, BackoffMax: d.opts.BackoffMax,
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
	path, err := store.RealPath(db)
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

// unlock releases the lock at once. Closing the file alone does not while a
// child process that is just starting still has its copy of the descriptor.
func unlock(lock *os.File) {
	syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	lock.Close()
}

// Close releases the database and its lock. Serve closes on its way out.
func (d *Daemon) Close() error {
	err := d.store.Close()
	unlock(d.lock)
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
		if t.HasURLPrefix() {
			return fmt.Errorf("target %q uses url_prefix and requires a per-watch webhook.url", name)
		}
		if err := t.ValidateArgs(rc.Args); err != nil {
			return fmt.Errorf("args: %w", err)
		}
	}
	if rc.MaxBodyBytes == nil {
		rc.MaxBodyBytes = d.cfg.MaxBodyBytes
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

func (d *Daemon) configWatches() ([]store.Watch, error) {
	var out []store.Watch
	seen := map[string]bool{}
	now := d.now()
	for _, spec := range d.cfg.Watches {
		if spec.ID == "" {
			return nil, errors.New("config watches need an id")
		}
		if seen[spec.ID] {
			return nil, fmt.Errorf("watch %s: duplicate id", spec.ID)
		}
		seen[spec.ID] = true
		w, err := d.prepareWatch(&spec, now, false)
		if err != nil {
			return nil, fmt.Errorf("watch %s: %w", spec.ID, err)
		}
		if len(spec.Headers) > 0 {
			resolved := make(map[string]string, len(spec.Headers))
			for name, v := range spec.Headers {
				val, err := target.ExpandEnv(v)
				if err != nil {
					return nil, fmt.Errorf("watch %s: header %s: %w", spec.ID, name, err)
				}
				resolved[name] = val
			}
			d.configHeaders[spec.ID] = resolved
		}
		out = append(out, w)
	}
	return out, nil
}

type policyError struct {
	code int
	msg  string
}

func (e *policyError) Error() string { return e.msg }

func watchDelivery(spec api.WatchSpec) (targets []string, webhookTarget string, webhook json.RawMessage, err error) {
	if spec.Target != "" {
		targets = append(targets, spec.Target)
	}
	if spec.Webhook != nil {
		webhookTarget = spec.Webhook.Target
		if webhookTarget == "" {
			webhookTarget = target.InlineWebhookName
		}
		raw, err := json.Marshal(spec.Webhook)
		if err != nil {
			return nil, "", nil, err
		}
		webhook = raw
		targets = append(targets, webhookTarget)
	}
	return targets, webhookTarget, webhook, nil
}

func parseWatchLifetime(spec api.WatchSpec, now time.Time, requireFuture bool) (expiresAt time.Time, ttl time.Duration, err error) {
	if spec.TTL != "" && spec.ExpiresAt != "" {
		return time.Time{}, 0, errors.New("set ttl or expires_at, not both")
	}
	if spec.TTL != "" {
		d, err := time.ParseDuration(spec.TTL)
		if err != nil || d <= 0 {
			return time.Time{}, 0, fmt.Errorf("ttl: want a positive duration, got %q", spec.TTL)
		}
		return time.Time{}, d, nil
	}
	if spec.ExpiresAt != "" {
		t, err := time.Parse(time.RFC3339Nano, spec.ExpiresAt)
		if err != nil {
			return time.Time{}, 0, fmt.Errorf("expires_at: want an RFC3339 timestamp, got %q", spec.ExpiresAt)
		}
		t = t.UTC()
		if t.Year() > 9999 { // the last year JSON timestamps can carry
			return time.Time{}, 0, fmt.Errorf("expires_at: %q is past the year 9999 in UTC", spec.ExpiresAt)
		}
		if requireFuture && !t.After(now) {
			return time.Time{}, 0, errors.New("expires_at must be in the future")
		}
		return t, 0, nil
	}
	return time.Time{}, 0, nil
}

func (d *Daemon) matchesInlineWebhookAllowlist(rawURL string) bool {
	for _, prefix := range d.inlineWebhookPrefixes {
		if target.MatchURLPrefix(rawURL, prefix) == nil {
			return true
		}
	}
	return false
}

// checkInline holds an API watch's inline webhook to the allowlist as it is
// now, so taking a prefix off it also stops the wakes already queued. Only
// config watches may post anywhere.
func (d *Daemon) checkInline(watchOrigin, rawURL string) error {
	if watchOrigin == store.OriginConfig || d.matchesInlineWebhookAllowlist(rawURL) {
		return nil
	}
	return errInlineNotAllowed(rawURL)
}

func errInlineNotAllowed(rawURL string) error {
	return fmt.Errorf("inline webhook url %q does not match any inline_webhooks.allowed_url_prefixes", redact.URL(rawURL))
}

func (d *Daemon) prepareWatch(spec *api.WatchSpec, now time.Time, isAPI bool) (store.Watch, error) {
	k, ok := d.kinds[spec.Kind]
	if !ok {
		return store.Watch{}, fmt.Errorf("unknown kind %q (want %s)", spec.Kind, d.kindNames())
	}
	subject, err := k.Subject(*spec)
	if err != nil {
		return store.Watch{}, err
	}
	if spec.Target == "" && spec.Webhook == nil {
		return store.Watch{}, errors.New("watch requires target or webhook")
	}
	if spec.Target != "" {
		t := d.targets[spec.Target]
		if t == nil {
			return store.Watch{}, fmt.Errorf("no target named %q in config", spec.Target)
		}
		if t.HasURLPrefix() {
			return store.Watch{}, fmt.Errorf("target %q uses url_prefix; reference it with webhook.target and webhook.url", spec.Target)
		}
		if err := t.ValidateArgs(spec.Args); err != nil {
			return store.Watch{}, err
		}
	}
	if spec.Webhook != nil {
		if isAPI && (spec.Webhook.Bearer != "" || spec.Webhook.Secret != "" || len(spec.Webhook.SecretHeaders) > 0) {
			return store.Watch{}, &policyError{
				code: http.StatusForbidden,
				msg:  "API watches cannot supply webhook credential refs (bearer, secret, secret_headers); configure a webhook target in rouse.yaml and reference it with webhook.target",
			}
		}
		if spec.Webhook.Target != "" {
			if spec.Target == spec.Webhook.Target {
				return store.Watch{}, fmt.Errorf("target and webhook.target cannot both be %q", spec.Target)
			}
			wt := d.targets[spec.Webhook.Target]
			if wt == nil {
				return store.Watch{}, fmt.Errorf("no target named %q in config", spec.Webhook.Target)
			}
			if !wt.IsWebhook() {
				return store.Watch{}, fmt.Errorf("webhook.target %q is not a webhook target", spec.Webhook.Target)
			}
			if err := wt.ValidateWatchWebhook(spec.Webhook); err != nil {
				return store.Watch{}, err
			}
		} else {
			if isAPI {
				if len(d.inlineWebhookPrefixes) == 0 {
					return store.Watch{}, &policyError{
						code: http.StatusForbidden,
						msg:  "inline webhooks without webhook.target are disabled; configure a webhook target or inline_webhooks.allowed_url_prefixes in rouse.yaml",
					}
				}
				if err := target.NormalizeAndValidateWebhookSpec(spec.Webhook, false); err != nil {
					return store.Watch{}, err
				}
				if !d.matchesInlineWebhookAllowlist(spec.Webhook.URL) {
					return store.Watch{}, &policyError{
						code: http.StatusForbidden,
						msg:  errInlineNotAllowed(spec.Webhook.URL).Error(),
					}
				}
			} else {
				if err := target.NormalizeAndValidateWebhookSpec(spec.Webhook, true); err != nil {
					return store.Watch{}, err
				}
			}
		}
	}
	if strings.ContainsFunc(spec.ExternalRef, unicode.IsControl) {
		return store.Watch{}, errors.New("external_ref must not contain control characters")
	}
	expiresAt, ttl, err := parseWatchLifetime(*spec, now, isAPI)
	if err != nil {
		return store.Watch{}, err
	}
	if _, err := d.watchPolicy(*spec); err != nil {
		return store.Watch{}, fmt.Errorf("policy: %w", err)
	}
	if _, err := positiveDuration("poll_backoff_max", spec.PollBackoffMax, 0); err != nil {
		return store.Watch{}, err
	}
	interval := api.DefaultInterval
	if spec.Interval != "" {
		if interval, err = parseInterval(spec.Interval); err != nil {
			return store.Watch{}, err
		}
	}
	var raw json.RawMessage
	if spec.ID != "" {
		if raw, err = json.Marshal(spec); err != nil {
			return store.Watch{}, err
		}
	}
	return store.Watch{
		ID:        spec.ID,
		Subject:   subject,
		ResetKey:  k.ResetKey(*spec),
		Ref:       spec.ExternalRef,
		Spec:      raw,
		Interval:  interval,
		TTL:       ttl,
		ExpiresAt: expiresAt,
	}, nil
}

type verifyError struct {
	code int
	msg  string
	err  error
}

func (e *verifyError) Error() string { return e.msg }
func (e *verifyError) Unwrap() error { return e.err }

func verifyErrorCode(err error) int {
	var se *source.StatusError
	if errors.As(err, &se) && se.Code >= 400 && se.Code < 500 {
		return http.StatusUnprocessableEntity
	}
	return http.StatusBadGateway
}

func (d *Daemon) daemonCtx() context.Context {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stopCtx
}

// addWatch stores w, prepared from spec, as an API watch under a fresh ID.
// Unless noVerify is true, it performs the initial poll before persisting so
// unreachable or unauthorized watches fail fast, and commits the watch and its
// baseline snapshot in one transaction. Both paths stamp created_at (and
// derive relative ttl from created_at, or check absolute expires_at) inside
// the serialized SQLite write transaction after BeginTx.
func (d *Daemon) addWatch(ctx context.Context, spec api.WatchSpec, w store.Watch, noVerify bool) (api.Watch, error) {
	targets, webhookTarget, webhook, err := watchDelivery(spec)
	if err != nil {
		return api.Watch{}, err
	}
	var (
		k          Kind
		policy     transition.Policy
		started    time.Time
		observed   time.Time
		obs        transition.Observation
		nextCursor json.RawMessage
		changed    bool
		cache      *source.Cache
	)
	if !noVerify {
		k = d.kinds[spec.Kind]
		if policy, err = d.watchPolicy(spec); err != nil {
			return api.Watch{}, err
		}
		pollCtx := ctx
		if stopCtx := d.daemonCtx(); stopCtx != nil {
			var cancelPoll context.CancelFunc
			pollCtx, cancelPoll = context.WithCancel(ctx)
			stop := context.AfterFunc(stopCtx, cancelPoll)
			defer func() {
				stop()
				cancelPoll()
			}()
		}
		started = d.now()
		obs, nextCursor, changed, cache, err = d.pollWatch(pollCtx, k, nil, nil, spec, policy, w.Interval)
		if err != nil {
			reason := redact.Secrets(err.Error())
			// The client may have left, and then only the log has the reason.
			d.log.Warn("watch refused", "subject", w.Subject, "err", reason)
			return api.Watch{}, &verifyError{code: verifyErrorCode(err), msg: fmt.Sprintf("verify watch %s: %s", w.Subject, reason), err: err}
		}
		observed = d.now()
		w.LastPollAt = started
	}
	w.Origin = store.OriginAPI
	spec.ID = newID()
	raw, err := json.Marshal(spec)
	if err != nil {
		return api.Watch{}, err
	}
	w.ID, w.Spec = spec.ID, raw
	initial := &store.Update{
		Stream: store.WatchStream(w.ID), Subject: w.Subject, WatchID: w.ID, WatchRef: w.Ref,
		Targets: targets, Args: spec.Args, WebhookTarget: webhookTarget, Webhook: webhook, Cursor: nextCursor,
		Trace: ingressOf(ctx).Context,
	}
	if !noVerify && (changed || len(nextCursor) > 0) {
		initial.Eval = func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return evaluateWatch(k, prev, obs, policy, observed)
		}
	}
	ok, res, err := d.store.InsertWatchWithBaseline(ctx, w, observed, initial)
	if err != nil {
		return api.Watch{}, err
	}
	if !ok {
		return api.Watch{}, fmt.Errorf("watch id %s is taken", w.ID)
	}
	if res.Active {
		if !noVerify {
			cache.Seal()
			d.mu.Lock()
			if d.pollers[w.ID] == nil {
				d.pollers[w.ID] = &poller{spec: spec, kind: k, policy: policy, ready: true, cache: cache}
			}
			d.mu.Unlock()
			d.dropRetired(context.WithoutCancel(ctx), w.ID)
		}
		signal(d.pollWake)
	}
	if res.Transitions > 0 {
		ingressOf(ctx).outcome = outcomeEnqueued
		d.log.Info("transition", "watch", w.ID, "subject", w.Subject)
		d.outbox.Notify()
	}
	return d.toAPIWatch(res.Watch)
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
// done, then shuts down gracefully and closes the database. It lets the requests
// under way finish, for at most shutdown_timeout if the config sets one.
func (d *Daemon) Serve(ctx context.Context) error {
	d.started = d.now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d.mu.Lock()
	d.stopCtx = ctx
	d.mu.Unlock()

	var servers []*http.Server
	errc := make(chan error, 2)
	serve := func(ln net.Listener, h http.Handler) {
		// The handler bounds bodies and responses, which differ by endpoint.
		srv := &http.Server{Handler: h, ReadHeaderTimeout: headerTimeout, IdleTimeout: headerTimeout}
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
		"targets", len(d.targets), "routes", len(d.routes), "api_tokens", len(d.tokens.entries))

	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	cancel()
	drain := context.Background()
	if d.shutdownTimeout > 0 {
		var done context.CancelFunc
		drain, done = context.WithTimeout(drain, d.shutdownTimeout)
		defer done()
	}
	// All at once: a listener must not take requests while another one drains.
	var draining sync.WaitGroup
	for _, srv := range servers {
		draining.Go(func() {
			if srv.Shutdown(drain) != nil {
				srv.Close()
			}
		})
	}
	draining.Wait()
	loops.Wait()
	d.polls.Wait()
	d.log.Info("rouse stopped")
	return errors.Join(err, d.Close())
}

func (d *Daemon) pollLoop(ctx context.Context) {
	expiry := chore{name: "expire watches", run: d.expireDue}
	polls := chore{name: "claim polls", run: d.claimDue}
	for {
		next := earliest(d.attempt(ctx, &expiry), d.attempt(ctx, &polls))
		var due <-chan time.Time
		if !next.IsZero() {
			due = time.After(max(next.Sub(d.now()), 0))
		}
		select {
		case <-ctx.Done():
			return
		case <-d.pollWake:
		case <-due:
		}
	}
}

// chore is a part of the poll loop that backs off on its own when it fails, so
// that it neither holds up the other nor runs again each time the other is due.
type chore struct {
	name string
	// run does what is due and returns when there is more, or zero for never.
	run      func(context.Context) (time.Time, error)
	failures int
	retryAt  time.Time // by the real clock
}

// attempt runs c unless it is backing off, and returns when to attempt it again.
func (d *Daemon) attempt(ctx context.Context, c *chore) time.Time {
	if wait := time.Until(c.retryAt); wait > 0 {
		return d.now().Add(wait)
	}
	next, err := c.run(ctx)
	if err == nil {
		c.failures, c.retryAt = 0, time.Time{}
		return next
	}
	if ctx.Err() != nil {
		return time.Time{}
	}
	d.log.Error(c.name, "err", err)
	c.failures++
	wait := outbox.Backoff(cmp.Or(d.opts.BackoffBase, outbox.DefaultBackoffBase), cmp.Or(d.opts.BackoffMax, outbox.DefaultBackoffMax), c.failures)
	c.retryAt = time.Now().Add(wait)
	return d.now().Add(wait)
}

// expireDue retires the watches past their deadline, and returns the next deadline.
func (d *Daemon) expireDue(ctx context.Context) (time.Time, error) {
	if err := d.expireDueWatches(ctx); err != nil {
		return time.Time{}, err
	}
	next, _, err := d.store.NextExpiryAt(ctx)
	return next, err
}

// claimDue starts the polls that are due, and returns when the next one is.
func (d *Daemon) claimDue(ctx context.Context) (time.Time, error) {
	now := d.now()
	due, err := d.store.ClaimDuePolls(ctx, now)
	if err != nil {
		return time.Time{}, err
	}
	for _, w := range due {
		d.startPoll(ctx, w)
	}
	next, _, err := d.store.NextPollAt(ctx, now)
	return next, err
}

// earliest is the first of two times, either of which may be zero for never.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// startPoll polls a claimed watch, after the poll it already has running if any.
func (d *Daemon) startPoll(ctx context.Context, w store.Watch) {
	d.mu.Lock()
	defer d.mu.Unlock()
	p := d.pollers[w.ID]
	if p == nil {
		p = &poller{}
		d.pollers[w.ID] = p
	}
	if p.polling {
		p.rerun = true
		return
	}
	p.polling = true
	d.polls.Add(1)
	go d.poll(ctx, w, p)
}

// logQueued logs the root of a wake that no request made, or the child of the
// folded delivery that did. The work behind it began at started.
func (d *Daemon) logQueued(parent, span trace.Context, started time.Time) {
	d.spans.Log(trace.Span{
		Context: span, Parent: parent.SpanID, Op: trace.OpIngress,
		Duration: d.now().Sub(started), Outcome: outcomeEnqueued,
	})
}

func (d *Daemon) expireDueWatches(ctx context.Context) error {
	started := d.now()
	roots := map[string]trace.Context{}
	expired, err := d.store.ExpireWatches(ctx, func(w store.Watch) (store.ExpireResolution, error) {
		var spec api.WatchSpec
		if err := json.Unmarshal(w.Spec, &spec); err != nil {
			return store.ExpireResolution{}, err
		}
		targets, webhookTarget, webhook, err := watchDelivery(spec)
		if err != nil {
			return store.ExpireResolution{}, err
		}
		roots[w.ID] = trace.New().Child()
		return store.ExpireResolution{Targets: targets, Args: spec.Args, WebhookTarget: webhookTarget, Webhook: webhook, Trace: roots[w.ID]}, nil
	})
	if err != nil || len(expired) == 0 {
		return err
	}
	d.mu.Lock()
	for _, w := range expired {
		d.dropPollerLocked(w.ID)
	}
	d.mu.Unlock()
	for _, w := range expired {
		d.log.Info("watch expired", "watch", w.ID, "subject", w.Subject, "ref", w.Ref)
		d.logQueued(trace.Context{}, roots[w.ID], started)
	}
	d.outbox.Notify()
	return nil
}

// unwatched drops the pollers of deleted watches and wakes the outbox, since
// deleting a watch can release its folds.
func (d *Daemon) unwatched(ids ...string) {
	d.mu.Lock()
	for _, id := range ids {
		d.dropPollerLocked(id)
	}
	d.mu.Unlock()
	d.outbox.Notify()
}

// dropGone drops a claim whose recipient is gone, with its watch. It leaves the
// wakes of a watch that also wakes another target, and of one the config
// declares, which only the config may remove.
func (d *Daemon) dropGone(ctx context.Context, claim *store.Claim, errMsg string) (bool, error) {
	dropped, w, err := d.store.Drop(ctx, claim, func(w store.Watch) bool {
		var spec api.WatchSpec
		return json.Unmarshal(w.Spec, &spec) == nil && (spec.Target == "" || spec.Webhook == nil)
	}, errMsg)
	if w != nil {
		d.unwatched(w.ID)
		d.log.Warn("unwatched, as its recipient is gone", "watch", w.ID, "subject", w.Subject, "ref", w.Ref)
	}
	return dropped, err
}

// poll polls w, and again right away if it came due while polling (a fold
// nudged it).
func (d *Daemon) poll(ctx context.Context, w store.Watch, p *poller) {
	defer d.polls.Done()
	for {
		ok := d.pollOnce(ctx, w.ID, p)
		d.mu.Lock()
		rerun := p.rerun && !p.retired && ctx.Err() == nil
		p.polling, p.rerun = rerun, false
		if p.retired {
			delete(d.pollers, w.ID)
		}
		d.mu.Unlock()
		if !ok {
			d.dropRetired(ctx, w.ID)
			d.outbox.Notify() // Retiring or holding a watch releases its folds.
		}
		if !rerun {
			return
		}
	}
}

// dropPollerLocked drops a retired watch's poller, or has its running poll do
// so at the end. Until then it stays filed, so that a claim made before the
// watch went cannot start a second poll beside it.
func (d *Daemon) dropPollerLocked(id string) {
	if p := d.pollers[id]; p != nil && p.polling {
		p.retired = true
		return
	}
	delete(d.pollers, id)
}

// dropRetired drops the poller of a watch that was deleted or expired between
// the commit that made it pollable and the moment its poller was filed, too
// late for the deletion to find it.
func (d *Daemon) dropRetired(ctx context.Context, id string) {
	w, err := d.store.Watch(ctx, id)
	if errors.Is(err, store.ErrNotFound) || err == nil && w.Status != store.Active {
		d.mu.Lock()
		d.dropPollerLocked(id)
		d.mu.Unlock()
	}
}

// pollWatch runs one poll of spec against a fresh view of base. On a GitHub
// 401 where a different non-empty token resolves after the reset, it retries
// once before failing.
//
// A request that outlasts the watch's interval has gone stale, so it ends then.
// A watch that polls faster than the default still gives a request the default
// interval: a slow answer only delays its next poll, as its polls never overlap.
func (d *Daemon) pollWatch(ctx context.Context, k Kind, base *source.Cache, cursor json.RawMessage, spec api.WatchSpec, policy transition.Policy, interval time.Duration) (transition.Observation, json.RawMessage, bool, *source.Cache, error) {
	ctx = source.WithRequestTimeout(ctx, max(interval, api.DefaultInterval))
	cache := base.Next()
	obs, nextCursor, changed, err := k.Poll(ctx, cache, cursor, spec, policy)
	var se *source.StatusError
	if strings.HasPrefix(spec.Kind, "github.") && errors.As(err, &se) && se.Code == http.StatusUnauthorized && d.github.Token.Refresh(ctx) {
		cache = base.Next()
		obs, nextCursor, changed, err = k.Poll(ctx, cache, cursor, spec, policy)
	}
	return obs, nextCursor, changed, cache, err
}

// pollOnce polls a watch unless it has gone or been held back since it was
// claimed. It reports whether the poll succeeded and left the watch active.
func (d *Daemon) pollOnce(ctx context.Context, id string, p *poller) bool {
	w, err := d.store.Watch(ctx, id)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) && ctx.Err() == nil {
			d.log.Error("read claimed watch", "watch", id, "err", err)
		}
		return false
	}
	started := d.now()
	if w.Status != store.Active || started.Before(w.HoldUntil) {
		return false
	}
	if !w.ExpiresAt.IsZero() && !started.Before(w.ExpiresAt) {
		signal(d.pollWake)
		return false
	}
	if !p.ready {
		var spec api.WatchSpec
		if err := json.Unmarshal(w.Spec, &spec); err != nil {
			d.recordPollFailure(ctx, w, spec, started, err, true)
			return false
		}
		k, ok := d.kinds[spec.Kind]
		if !ok {
			d.recordPollFailure(ctx, w, spec, started, errors.New("unknown kind "+spec.Kind), true)
			return false
		}
		policy, err := d.watchPolicy(spec)
		if err != nil {
			d.recordPollFailure(ctx, w, spec, started, err, true)
			return false
		}
		if w.Origin == store.OriginConfig {
			spec.Headers = d.configHeaders[w.ID]
		}
		p.spec, p.kind, p.policy, p.ready = spec, k, policy, true
	}
	spec, k, policy := p.spec, p.kind, p.policy
	stream := store.WatchStream(w.ID)
	cursor, err := d.store.Cursor(ctx, stream)
	if err != nil {
		d.recordPollFailure(ctx, w, spec, started, err, false)
		return false
	}
	folded, err := d.store.LastFold(ctx)
	if err != nil {
		d.recordPollFailure(ctx, w, spec, started, err, false)
		return false
	}
	// A poll that a folded delivery nudged reports the change behind it, so it
	// continues that delivery's trace.
	traced, parent, err := d.store.FoldTrace(ctx, w.ID)
	if err != nil && ctx.Err() == nil {
		d.log.Error("read fold trace", "watch", w.ID, "err", err)
	}
	obs, nextCursor, changed, cache, err := d.pollWatch(ctx, k, p.cache, cursor, spec, policy, w.Interval)
	if err != nil {
		d.setCache(p, cache.Keep())
		var limited *source.RateLimitError
		if errors.As(err, &limited) {
			d.recordRateLimit(ctx, w, started, limited.Until, err)
			return false
		}
		d.recordPollFailure(ctx, w, spec, started, err, isPermanentPollError(err))
		return false
	}
	observed := d.now()
	batch := store.Batch{Poll: w.ID, PollStarted: started, Folded: folded, FoldTraced: traced}
	var span trace.Context
	if changed {
		parent = parent.OrNew()
		span = parent.Child()
		targets, webhookTarget, webhook, err := watchDelivery(spec)
		if err != nil {
			d.recordPollFailure(ctx, w, spec, started, err, true)
			return false
		}
		batch.Updates = []store.Update{{
			Stream: stream, Subject: w.Subject, WatchID: w.ID, WatchRef: w.Ref,
			Targets: targets, Args: spec.Args, WebhookTarget: webhookTarget, Webhook: webhook, Cursor: nextCursor, Trace: span,
			Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return evaluateWatch(k, prev, obs, policy, observed)
			},
		}}
	}
	res, err := d.store.Apply(ctx, observed, batch)
	if err != nil {
		d.setCache(p, cache.Keep())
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
	if !res.Active && !w.ExpiresAt.IsZero() && !d.now().Before(w.ExpiresAt) {
		signal(d.pollWake)
	}
	if res.Transitions > 0 {
		d.logQueued(parent, span, started)
		d.log.Info("transition", "watch", w.ID, "subject", w.Subject)
		d.outbox.Notify()
	}
	return res.Active
}

func (d *Daemon) setCache(p *poller, cache *source.Cache) {
	d.mu.Lock()
	p.cache = cache
	d.mu.Unlock()
}

func isPermanentPollError(err error) bool {
	var se *source.StatusError
	if !errors.As(err, &se) {
		return false
	}
	switch se.Code {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusGone:
		return true
	}
	return false
}

// outagePolicy is when the failing polls of spec wake, and the longest wait
// between them from then on.
func (d *Daemon) outagePolicy(spec api.WatchSpec) (after api.OutageAfter, backoffMax time.Duration) {
	after, backoffMax = d.outageAfter, d.pollBackoffMax
	if spec.OutageAfter != nil {
		after = *spec.OutageAfter
	}
	if own, err := time.ParseDuration(spec.PollBackoffMax); err == nil {
		backoffMax = own
	}
	return after, backoffMax
}

func pollBackoff(interval, backoffMax time.Duration, failures int) time.Duration {
	if interval <= 0 {
		interval = api.DefaultInterval
	}
	capDur := max(interval, backoffMax)
	delay := interval
	for i := 0; i < failures && delay < capDur; i++ {
		if delay > capDur/2 {
			delay = capDur
			break
		}
		delay *= 2
	}
	return min(delay, capDur)
}

func (d *Daemon) recordRateLimit(ctx context.Context, w store.Watch, started, after time.Time, pollErr error) {
	if ctx.Err() != nil {
		return
	}
	d.log.Warn("poll failed", "watch", w.ID, "subject", w.Subject, "err", pollErr)
	if after.IsZero() { // The upstream did not say how long.
		after = d.now().Add(w.Interval)
	}
	if err := d.store.RecordPoll(ctx, w.ID, started, after, pollErr.Error()); err != nil && ctx.Err() == nil {
		d.log.Error("record poll", "watch", w.ID, "err", err)
	}
	if !w.ExpiresAt.IsZero() && !d.now().Before(w.ExpiresAt) {
		signal(d.pollWake)
	}
}

func (d *Daemon) recordPollFailure(ctx context.Context, w store.Watch, spec api.WatchSpec, started time.Time, pollErr error, permanent bool) {
	if ctx.Err() != nil {
		return
	}
	msg := redact.Secrets(pollErr.Error())
	d.log.Warn("poll failed", "watch", w.ID, "subject", w.Subject, "err", msg)
	targets, webhookTarget, webhook, _ := watchDelivery(spec)
	outage, backoffMax := d.outagePolicy(spec)
	span := trace.New().Child()
	emitted, err := d.store.RecordPollFailure(ctx, store.PollFailure{
		WatchID:     w.ID,
		WatchRef:    w.Ref,
		Subject:     w.Subject,
		Started:     started,
		ErrMsg:      msg,
		Permanent:   permanent,
		Threshold:   outage.Failures,
		OutageAfter: outage.For,
		Backoff: func(interval time.Duration, failures int) time.Duration {
			return pollBackoff(interval, backoffMax, failures)
		},
		Targets:       targets,
		Args:          spec.Args,
		WebhookTarget: webhookTarget,
		Webhook:       webhook,
		Trace:         span,
	})
	if err != nil && ctx.Err() == nil {
		d.log.Error("record poll", "watch", w.ID, "err", err)
		return
	}
	if !w.ExpiresAt.IsZero() && !d.now().Before(w.ExpiresAt) {
		signal(d.pollWake)
	}
	if emitted {
		d.log.Warn("poll error wake", "watch", w.ID, "subject", w.Subject, "err", msg)
		d.logQueued(trace.Context{}, span, started)
		d.outbox.Notify()
	}
}

// pruneLoop applies dedupe_ttl, retention and max_db_bytes, and runs PRAGMA
// optimize, once per prune_interval.
func (d *Daemon) pruneLoop(ctx context.Context) {
	ticker := time.NewTicker(d.pruneInterval)
	defer ticker.Stop()
	for {
		d.pruneOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (d *Daemon) pruneOnce(ctx context.Context) {
	now := d.now()
	if d.dedupeTTL > 0 {
		if _, err := d.store.PruneDeliveries(ctx, now.Add(-d.dedupeTTL)); err != nil && ctx.Err() == nil {
			d.log.Error("prune deliveries", "err", err)
		}
	}
	if d.retention > 0 {
		st, err := d.store.PruneHistory(ctx, now.Add(-d.retention))
		if err != nil && ctx.Err() == nil {
			d.log.Error("prune history", "err", err)
		} else if st.Outbox > 0 || st.Events > 0 || st.Watches > 0 || st.Snapshots > 0 {
			d.log.Info("pruned history", "outbox", st.Outbox, "events", st.Events, "watches", st.Watches, "snapshots", st.Snapshots)
		}
	}
	if limit := d.cfg.MaxDBBytes; limit != nil {
		st, used, err := d.store.PruneToSize(ctx, *limit)
		if err != nil && ctx.Err() == nil {
			d.log.Error("prune to max_db_bytes", "err", err)
		} else if st.Events > 0 {
			d.log.Info("pruned to max_db_bytes", "outbox", st.Outbox, "events", st.Events, "used", used)
		}
		if err == nil && used > *limit {
			d.log.Warn("the database is over max_db_bytes without history left to prune", "used", used, "max_db_bytes", *limit)
		}
	}
	if err := d.store.Optimize(ctx); err != nil && ctx.Err() == nil {
		d.log.Error("optimize store", "err", err)
	}
}

func parseInterval(raw string) (time.Duration, error) {
	// The store keeps milliseconds, so a shorter interval would become 0 and
	// poll back to back.
	d, err := time.ParseDuration(raw)
	if err != nil || d < time.Millisecond {
		return 0, fmt.Errorf("interval: want a positive duration of at least 1ms, got %q", raw)
	}
	return d, nil
}

func (d *Daemon) logRateLimitTransition(st source.RateLimitStatus) {
	appendObserved := func(args []any) []any {
		if st.Observed {
			args = append(args, "remaining", st.Remaining)
		}
		if st.Limit > 0 {
			args = append(args, "limit", st.Limit)
		}
		if st.HasUsed {
			args = append(args, "used", st.Used)
		}
		if !st.ResetAt.IsZero() {
			args = append(args, "reset_at", st.ResetAt.UTC().Format(time.RFC3339))
		}
		return args
	}
	if st.Paused {
		d.log.Warn("github rate limit paused", appendObserved([]any{"until", st.Until.UTC().Format(time.RFC3339)})...)
		return
	}
	d.log.Info("github rate limit resumed", appendObserved(nil)...)
}

func (d *Daemon) rateLimitHealth() api.RateLimitHealth {
	st := d.github.RateLimitStatus()
	out := api.RateLimitHealth{
		Paused:           st.Paused,
		RateLimitedUntil: st.Until,
		Limit:            st.Limit,
		ResetAt:          st.ResetAt,
		UpdatedAt:        st.UpdatedAt,
	}
	if st.Observed {
		rem := st.Remaining
		out.Remaining = &rem
	}
	if st.HasUsed {
		used := st.Used
		out.Used = &used
	}
	return out
}

func (d *Daemon) targetNames() []string {
	return slices.Sorted(maps.Keys(d.targets))
}
