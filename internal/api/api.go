// Package api holds the control API's wire types and its client. The daemon
// serves it under /api/v1 on a Unix socket, or over HTTP with a bearer token.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// PolicySpec is a transition policy as users write it. Every field is
// optional so layers can stack: a watch's own policy over the config's
// defaults for its kind, over the kind's built-in defaults.
type PolicySpec struct {
	// Noisy and Quiet replace the inherited field lists. null inherits; [] means
	// none. A field one of them names leaves the other's inherited list, so
	// noisy [checks] over a quiet [checks] default makes checks noisy.
	Noisy []string `json:"noisy"`
	Quiet []string `json:"quiet"`
	// Ignore adds to the inherited filters.
	Ignore        []transition.Filter `json:"ignore,omitempty"`
	EmitInitial   *bool               `json:"emit_initial,omitempty"`
	MaxNoisyWakes *int                `json:"max_noisy_wakes,omitempty"`
	Cooldown      string              `json:"cooldown,omitempty"`
	EmitWhen      transition.Match    `json:"emit_when,omitempty"`
	SuppressWhen  transition.Match    `json:"suppress_when,omitempty"`
	AutoComplete  transition.Match    `json:"auto_complete,omitempty"`
}

func (p PolicySpec) Over(base PolicySpec) PolicySpec {
	out := base
	switch {
	case p.Noisy != nil && p.Quiet != nil:
		out.Noisy, out.Quiet = p.Noisy, p.Quiet
	case p.Noisy != nil:
		out.Noisy, out.Quiet = p.Noisy, without(base.Quiet, p.Noisy)
	case p.Quiet != nil:
		out.Noisy, out.Quiet = without(base.Noisy, p.Quiet), p.Quiet
	}
	out.Ignore = append(append([]transition.Filter(nil), base.Ignore...), p.Ignore...)
	if p.EmitInitial != nil {
		out.EmitInitial = p.EmitInitial
	}
	if p.MaxNoisyWakes != nil {
		out.MaxNoisyWakes = p.MaxNoisyWakes
	}
	if p.Cooldown != "" {
		out.Cooldown = p.Cooldown
	}
	if p.EmitWhen != nil {
		out.EmitWhen = p.EmitWhen
	}
	if p.SuppressWhen != nil {
		out.SuppressWhen = p.SuppressWhen
	}
	if p.AutoComplete != nil {
		out.AutoComplete = p.AutoComplete
	}
	return out
}

// without returns a copy of list less the names in drop.
func without(list, drop []string) []string {
	return slices.DeleteFunc(slices.Clone(list), func(name string) bool { return slices.Contains(drop, name) })
}

// DefaultMaxNoisyWakes is the default cap on noisy-only wakes between
// substantive changes. Three noisy wakes show the start of a comment burst
// without pinning an agent to a storm.
const DefaultMaxNoisyWakes = 3

// RouteDefaults returns the built-in policy overrides for webhook routes.
// A route wakes on a subject's first delivery, since a delivery is news.
func RouteDefaults() PolicySpec {
	emitInitial := true
	return PolicySpec{EmitInitial: &emitInitial}
}

// Resolve layers policy specs from lowest to highest precedence over rouse's
// built-in defaults (max_noisy_wakes=3, emit_initial=false) and compiles the
// result into a transition.Policy.
func Resolve(layers ...PolicySpec) (transition.Policy, error) {
	emitInitial := false
	maxNoisy := DefaultMaxNoisyWakes
	spec := PolicySpec{
		EmitInitial:   &emitInitial,
		MaxNoisyWakes: &maxNoisy,
	}
	for _, layer := range layers {
		spec = layer.Over(spec)
	}
	cfg := transition.PolicyConfig{
		Noisy:         spec.Noisy,
		Quiet:         spec.Quiet,
		Ignore:        spec.Ignore,
		EmitInitial:   *spec.EmitInitial,
		MaxNoisyWakes: *spec.MaxNoisyWakes,
		EmitWhen:      spec.EmitWhen,
		SuppressWhen:  spec.SuppressWhen,
		AutoComplete:  spec.AutoComplete,
	}
	if spec.Cooldown != "" {
		d, err := time.ParseDuration(spec.Cooldown)
		if err != nil {
			return transition.Policy{}, fmt.Errorf("cooldown: %w", err)
		}
		cfg.Cooldown = d
	}
	return transition.Compile(cfg)
}

// DefaultInterval is the poll interval when a watch omits interval.
const DefaultInterval = time.Minute

type WatchSpec struct {
	// ID is chosen by the daemon for API watches and required for config watches.
	ID string `json:"id,omitempty"`
	// Kind is github.pr, github.issue, github.run, github.repo or http.json.
	Kind string `json:"kind"`
	// Ref is owner/repo#number for GitHub kinds, owner/repo for github.repo,
	// a URL for http.json.
	Ref string `json:"ref"`
	// ExternalRef is an optional external correlation key (--ref) indexed for
	// lookup and idempotent cancellation, and included in outbound envelopes.
	ExternalRef string `json:"external_ref,omitempty"`
	// Target names a configured target. At least one of Target or Webhook is required.
	Target string `json:"target,omitempty"`
	// Webhook configures an optional inline per-watch HTTP webhook callback sink.
	Webhook *target.WebhookSpec `json:"webhook,omitempty"`
	Args    map[string]string   `json:"args,omitempty"`
	// Interval between polls, such as "60s". Default 60s.
	Interval string `json:"interval,omitempty"`
	// TTL bounds the watch's lifetime from creation (mutually exclusive with ExpiresAt).
	TTL string `json:"ttl,omitempty"`
	// ExpiresAt bounds the watch's lifetime to an RFC3339 timestamp (mutually exclusive with TTL).
	ExpiresAt string `json:"expires_at,omitempty"`
	// Fields (http.json) maps field names to dot paths in the response.
	Fields map[string]string `json:"fields,omitempty"`
	// Headers (http.json) are sent with each poll. Values expand ${ENV} only
	// in watches the config file declares. API watches send them as written,
	// so an API client cannot read the daemon's environment.
	Headers map[string]string `json:"headers,omitempty"`
	// OnceDone completes the watch at the kind's terminal state (merged or
	// closed PR, closed issue, completed run) unless the policy sets
	// auto_complete. github.repo and http.json have none, so they need it.
	OnceDone bool       `json:"once_done,omitempty"`
	Policy   PolicySpec `json:"policy"`
}

type Watch struct {
	ID         string    `json:"id"`
	Subject    string    `json:"subject"`
	Ref        string    `json:"ref,omitempty"`
	Status     string    `json:"status"`
	Origin     string    `json:"origin"`
	Spec       WatchSpec `json:"spec"`
	ExpiresAt  time.Time `json:"expires_at,omitzero"`
	NextPollAt time.Time `json:"next_poll_at,omitzero"`
	LastPollAt time.Time `json:"last_poll_at,omitzero"`
	LastError  string    `json:"last_error,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

type CancelByRefResult struct {
	Ref       string   `json:"ref"`
	Cancelled int      `json:"cancelled"`
	IDs       []string `json:"ids"`
}

type Event struct {
	ID         int64           `json:"id"`
	Subject    string          `json:"subject"`
	WatchID    string          `json:"watch_id,omitempty"`
	Ref        string          `json:"ref,omitempty"`
	Route      string          `json:"route,omitempty"`
	Kind       string          `json:"kind"`
	Summary    string          `json:"summary"`
	Transition json.RawMessage `json:"transition"`
	CreatedAt  time.Time       `json:"created_at"`
}

type OutboxRow struct {
	ID            int64     `json:"id"`
	EventID       int64     `json:"event_id"`
	Subject       string    `json:"subject"`
	Target        string    `json:"target"`
	Status        string    `json:"status"`
	Attempts      int       `json:"attempts"`
	NextAttemptAt time.Time `json:"next_attempt_at,omitzero"`
	LastError     string    `json:"last_error,omitempty"`
	Summary       string    `json:"summary"`
	CreatedAt     time.Time `json:"created_at"`
	DeliveredAt   time.Time `json:"delivered_at,omitzero"`
}

type Route struct {
	Name           string    `json:"name"`
	Path           string    `json:"path"`
	Targets        []string  `json:"targets"`
	Fold           bool      `json:"fold,omitempty"`
	Deliveries     int64     `json:"deliveries"`
	Duplicates     int64     `json:"duplicates"`
	LastDeliveryAt time.Time `json:"last_delivery_at,omitzero"`
}

type Status struct {
	Version   string         `json:"version"`
	StartedAt time.Time      `json:"started_at"`
	DB        string         `json:"db"`
	Listen    string         `json:"listen,omitempty"`
	Socket    string         `json:"socket,omitempty"`
	Targets   []string       `json:"targets"`
	Routes    int            `json:"routes"`
	Watches   map[string]int `json:"watches"`
	Outbox    map[string]int `json:"outbox"`
	Events    int            `json:"events"`
	Folded    int            `json:"folded"` // webhook deliveries waiting for a watch to poll
	Delivery  DeliveryHealth `json:"delivery"`
}

// DeliveryHealth describes the wakes targets refuse, for a health probe to put
// its own limits on.
type DeliveryHealth struct {
	// Retrying counts the wakes that have failed and are neither delivered nor dead.
	Retrying int `json:"retrying"`
	// OldestRetryingAt is when the oldest of them was queued.
	OldestRetryingAt time.Time `json:"oldest_retrying_at,omitzero"`
	// MaxRetryingAttempts is the most attempts any of them has had.
	MaxRetryingAttempts int `json:"max_retrying_attempts"`
	// LastDeadAt is when a wake last went dead, while the outbox still has it.
	LastDeadAt time.Time `json:"last_dead_at,omitzero"`
}

type Error struct {
	Error string `json:"error"`
}

// HealthStatus is the response body for GET /healthz. It says that the daemon
// serves, and nothing of its targets: restarting rouse mends none of them, and
// anyone who can reach the port may ask. Status has those.
type HealthStatus struct {
	OK bool `json:"ok"`
}

// HookDuplicate is the 200 OK response body when a webhook delivery ID was
// already processed.
type HookDuplicate struct {
	Duplicate bool `json:"duplicate"`
}

// HookResult is the 202 Accepted response body for POST /hooks/{route}.
type HookResult struct {
	Items       int `json:"items"`
	Transitions int `json:"transitions"`
	Nudged      int `json:"nudged"`
}

type Client struct {
	base     string
	token    string
	endpoint string
	http     *http.Client
}

// NewClient talks to baseURL with token when baseURL is set, else to the
// daemon's Unix socket.
func NewClient(baseURL, token, socket string) *Client {
	if baseURL != "" {
		base := strings.TrimRight(baseURL, "/")
		return &Client{base: base, token: token, endpoint: base, http: &http.Client{Timeout: 30 * time.Second, CheckRedirect: sameHost}}
	}
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}}
	return &Client{base: "http://rouse", endpoint: socket, http: &http.Client{Transport: tr, Timeout: 30 * time.Second}}
}

// sameHost follows a redirect only on the same host and port, or from http to
// https there. net/http itself would carry the token to another port, a
// subdomain or plain http, and the request body anywhere.
func sameHost(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 { // net/http's own limit
		return errors.New("stopped after 10 redirects")
	}
	from, to := via[len(via)-1].URL, req.URL
	if to.Host != from.Host || (to.Scheme != from.Scheme && to.Scheme != "https") {
		return fmt.Errorf("refusing a redirect to another origin: %s", redact.URL(to.String()))
	}
	return nil
}

type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return e.Message }

// AddWatchOptions configures watch registration behavior on POST /api/v1/watches.
type AddWatchOptions struct {
	NoVerify bool
}

func (c *Client) AddWatch(ctx context.Context, spec WatchSpec, opts AddWatchOptions) (Watch, error) {
	var q url.Values
	if opts.NoVerify {
		q = url.Values{"no_verify": {"true"}}
	}
	var out Watch
	err := c.do(ctx, http.MethodPost, "/api/v1/watches", q, spec, &out)
	return out, err
}

// WatchListOptions filters GET /api/v1/watches.
type WatchListOptions struct {
	Ref    string
	Status string
}

func (c *Client) WatchesFiltered(ctx context.Context, opts WatchListOptions) ([]Watch, error) {
	q := url.Values{}
	if opts.Ref != "" {
		q.Set("ref", opts.Ref)
	}
	if opts.Status != "" {
		q.Set("status", opts.Status)
	}
	var out []Watch
	err := c.do(ctx, http.MethodGet, "/api/v1/watches", q, nil, &out)
	return out, err
}

func (c *Client) Watch(ctx context.Context, id string) (Watch, error) {
	var out Watch
	err := c.do(ctx, http.MethodGet, "/api/v1/watches/"+url.PathEscape(id), nil, nil, &out)
	return out, err
}

func (c *Client) DeleteWatch(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/api/v1/watches/"+url.PathEscape(id), nil, nil, nil)
}

func (c *Client) DeleteWatchByRef(ctx context.Context, ref string) (CancelByRefResult, error) {
	q := url.Values{"ref": {ref}}
	var out CancelByRefResult
	err := c.do(ctx, http.MethodDelete, "/api/v1/watches", q, nil, &out)
	return out, err
}

func (c *Client) Events(ctx context.Context, subject string, limit int) ([]Event, error) {
	q := url.Values{}
	if subject != "" {
		q.Set("subject", subject)
	}
	if limit != 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out []Event
	err := c.do(ctx, http.MethodGet, "/api/v1/events", q, nil, &out)
	return out, err
}

func (c *Client) Routes(ctx context.Context) ([]Route, error) {
	var out []Route
	err := c.do(ctx, http.MethodGet, "/api/v1/routes", nil, nil, &out)
	return out, err
}

func (c *Client) Outbox(ctx context.Context, status string, limit int) ([]OutboxRow, error) {
	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	if limit != 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out []OutboxRow
	err := c.do(ctx, http.MethodGet, "/api/v1/outbox", q, nil, &out)
	return out, err
}

func (c *Client) RetryOutbox(ctx context.Context, id int64) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/api/v1/outbox/%d/retry", id), nil, nil, nil)
}

func (c *Client) Status(ctx context.Context) (Status, error) {
	var out Status
	err := c.do(ctx, http.MethodGet, "/api/v1/status", nil, nil, &out)
	return out, err
}

// do sends in (if non-nil) as JSON and decodes the response into out (if non-nil).
func (c *Client) do(ctx context.Context, method, path string, query url.Values, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	u := c.base + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			err = uerr.Err
		}
		return fmt.Errorf("cannot reach the rouse daemon at %s (is rouse serve running?): %w", c.endpoint, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		var e Error
		if json.Unmarshal(data, &e) != nil || e.Error == "" {
			e.Error = resp.Status
		}
		// The error may quote what a polled source answered.
		return &APIError{Code: resp.StatusCode, Message: transition.OneLine(e.Error)}
	}
	if out == nil || len(data) == 0 {
		return nil
	}
	return json.Unmarshal(data, out)
}

func IsNotFound(err error) bool {
	var e *APIError
	return errors.As(err, &e) && e.Code == http.StatusNotFound
}
