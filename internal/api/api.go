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
	Ignore      []transition.Filter `json:"ignore,omitempty"`
	EmitInitial *bool               `json:"emit_initial,omitempty"`
	// MaxNoisyWakes caps the noisy wakes between substantive changes. Omitted
	// means no cap, and 0 that noisy changes never wake.
	MaxNoisyWakes *int             `json:"max_noisy_wakes,omitempty"`
	Cooldown      string           `json:"cooldown,omitempty"`
	EmitWhen      transition.Match `json:"emit_when,omitempty"`
	SuppressWhen  transition.Match `json:"suppress_when,omitempty"`
	AutoComplete  transition.Match `json:"auto_complete,omitempty"`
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

// RouteDefaults returns the built-in policy overrides for webhook routes.
// A route wakes on a subject's first delivery, since a delivery is news.
func RouteDefaults() PolicySpec {
	emitInitial := true
	return PolicySpec{EmitInitial: &emitInitial}
}

// Resolve layers policy specs from lowest to highest precedence over rouse's
// built-in defaults (emit_initial=false, no cap on noisy wakes) and compiles the
// result into a transition.Policy.
func Resolve(layers ...PolicySpec) (transition.Policy, error) {
	emitInitial := false
	spec := PolicySpec{EmitInitial: &emitInitial}
	for _, layer := range layers {
		spec = layer.Over(spec)
	}
	cfg := transition.PolicyConfig{
		Noisy:         spec.Noisy,
		Quiet:         spec.Quiet,
		Ignore:        spec.Ignore,
		EmitInitial:   *spec.EmitInitial,
		MaxNoisyWakes: spec.MaxNoisyWakes,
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
	OnceDone bool `json:"once_done,omitempty"`
	// OutageAfter and PollBackoffMax replace the config's for this watch.
	OutageAfter    *OutageAfter `json:"outage_after,omitempty"`
	PollBackoffMax string       `json:"poll_backoff_max,omitempty"`
	Policy         PolicySpec   `json:"policy"`
}

// OutageAfter says when failing polls are an outage, which wakes once: after a
// number of failures in a row, written as a number, or once they have gone on for
// some time, written as a duration. One of the two is set.
type OutageAfter struct {
	Failures int
	For      time.Duration
}

func ParseOutageAfter(s string) (OutageAfter, error) {
	if n, err := strconv.Atoi(s); err == nil && n > 0 {
		return OutageAfter{Failures: n}, nil
	}
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		return OutageAfter{For: d}, nil
	}
	return OutageAfter{}, fmt.Errorf("outage_after: want a positive number of failures or a positive duration, got %q", s)
}

func (o OutageAfter) MarshalJSON() ([]byte, error) {
	if o.For > 0 {
		return json.Marshal(o.For.String())
	}
	return json.Marshal(o.Failures)
}

func (o *OutageAfter) UnmarshalJSON(b []byte) (err error) {
	s := string(b)
	if b[0] == '"' {
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
	}
	*o, err = ParseOutageAfter(s)
	return err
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

// WatchPatch updates mutable fields of an active API watch in place.
type WatchPatch struct {
	Interval string `json:"interval"`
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
	Version   string          `json:"version"`
	StartedAt time.Time       `json:"started_at"`
	DB        string          `json:"db"`
	Listen    string          `json:"listen,omitempty"`
	Socket    string          `json:"socket,omitempty"`
	Targets   []string        `json:"targets"`
	Routes    int             `json:"routes"`
	Watches   map[string]int  `json:"watches"`
	Outbox    map[string]int  `json:"outbox"`
	Events    int             `json:"events"`
	Folded    int             `json:"folded"` // webhook deliveries waiting for a watch to poll
	Delivery  DeliveryHealth  `json:"delivery"`
	RateLimit RateLimitHealth `json:"rate_limit"`
}

// RateLimitHealth describes the GitHub REST API rate-limit state, for a health
// probe to alert on pauses or low remaining quota. GitHub counts some endpoints
// in separate windows. Limit, Remaining, Used and ResetAt describe the one with
// the least remaining, and are absent while no window is known that has yet to
// reset.
type RateLimitHealth struct {
	// Paused is true while GitHub polling is paused for a primary or secondary
	// rate limit.
	Paused bool `json:"paused"`
	// RateLimitedUntil is when the active pause lifts; absent when not paused.
	RateLimitedUntil time.Time `json:"rate_limited_until,omitzero"`
	// Limit is the window's X-RateLimit-Limit.
	Limit int `json:"limit,omitempty"`
	// Remaining is the window's lowest observed X-RateLimit-Remaining, a pointer
	// so 0 unambiguously means exhausted.
	Remaining *int `json:"remaining,omitempty"`
	// Used is the window's X-RateLimit-Used, or Limit - Remaining when GitHub
	// omits it; also absent when neither is known.
	Used *int `json:"used,omitempty"`
	// ResetAt is the window's X-RateLimit-Reset.
	ResetAt time.Time `json:"reset_at,omitzero"`
	// UpdatedAt is when the rate-limit state was last updated.
	UpdatedAt time.Time `json:"updated_at,omitzero"`
}

// DeliveryHealth describes the wakes targets refuse, for a health probe to put
// its own limits on.
type DeliveryHealth struct {
	// Retrying counts the wakes that have failed and are still to be settled.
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
// daemon's Unix socket. Only the context of a call bounds how long it takes: the
// daemon may have to poll a slow source, or read a long history, to answer.
func NewClient(baseURL, token, socket string) *Client {
	if baseURL != "" {
		base := strings.TrimRight(baseURL, "/")
		return &Client{base: base, token: token, endpoint: base, http: &http.Client{CheckRedirect: checkRedirect}}
	}
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}}
	return &Client{base: "http://rouse", endpoint: socket, http: &http.Client{Transport: tr, CheckRedirect: checkRedirect}}
}

// checkRedirect follows a redirect only on the same host and port, or from http
// to https there. net/http itself would carry the token to another port, a
// subdomain or plain http, and the request body anywhere. It refuses one back to
// a request already made. A longer chain ends with the request's context.
func checkRedirect(req *http.Request, via []*http.Request) error {
	from, to := via[len(via)-1].URL, req.URL
	if to.Host != from.Host || (to.Scheme != from.Scheme && to.Scheme != "https") {
		return fmt.Errorf("refusing a redirect to another origin: %s", redact.URL(to.String()))
	}
	for _, r := range via {
		if r.Method == req.Method && withoutFragment(r.URL) == withoutFragment(to) {
			return fmt.Errorf("refusing a redirect loop back to %s", redact.URL(to.String()))
		}
	}
	return nil
}

// withoutFragment is the URL as a server sees it.
func withoutFragment(u *url.URL) string {
	c := *u
	c.Fragment, c.RawFragment = "", ""
	return c.String()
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

func (c *Client) UpdateWatch(ctx context.Context, id string, patch WatchPatch) (Watch, error) {
	var out Watch
	err := c.do(ctx, http.MethodPatch, "/api/v1/watches/"+url.PathEscape(id), nil, patch, &out)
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

// Page selects rows of a list by ID. Rows come newest first, or oldest first with
// After set.
type Page struct {
	// Limit is the most rows to return. 0 leaves it to the daemon.
	Limit int
	// All asks for every row, whatever Limit is.
	All bool
	// Before keeps rows with a lower ID, unless 0.
	Before int64
	// After keeps rows with a higher ID, unless nil.
	After *int64
}

func (p Page) query() url.Values {
	q := url.Values{}
	switch {
	case p.All:
		q.Set("limit", "0")
	case p.Limit != 0:
		q.Set("limit", strconv.Itoa(p.Limit))
	}
	if p.Before != 0 {
		q.Set("before_id", strconv.FormatInt(p.Before, 10))
	}
	if p.After != nil {
		q.Set("after_id", strconv.FormatInt(*p.After, 10))
	}
	return q
}

// Headers of a list response that left rows out. The cursor to pass for the next
// page is in the one for the direction of the list.
const (
	HeaderHasMore      = "X-Rouse-Has-More"
	HeaderNextBeforeID = "X-Rouse-Next-Before-Id"
	HeaderNextAfterID  = "X-Rouse-Next-After-Id"
)

// Next says how a list goes on after the page returned.
type Next struct {
	HasMore bool
	// Before or After is the last row's ID when there are more, by the direction
	// of the list.
	Before int64
	After  int64
}

func parseNext(h http.Header) (Next, error) {
	n := Next{HasMore: h.Get(HeaderHasMore) == "true"}
	if !n.HasMore {
		return n, nil
	}
	name, into := HeaderNextBeforeID, &n.Before
	if h.Get(HeaderNextAfterID) != "" {
		name, into = HeaderNextAfterID, &n.After
	}
	id, err := strconv.ParseInt(h.Get(name), 10, 64)
	if err != nil {
		return Next{}, fmt.Errorf("the daemon sent a bad %s: %w", name, err)
	}
	*into = id
	return n, nil
}

func (c *Client) Events(ctx context.Context, subject string, limit int) ([]Event, error) {
	events, _, err := c.EventsPage(ctx, subject, Page{Limit: limit})
	return events, err
}

func (c *Client) EventsPage(ctx context.Context, subject string, p Page) ([]Event, Next, error) {
	q := p.query()
	if subject != "" {
		q.Set("subject", subject)
	}
	var out []Event
	next, err := c.list(ctx, "/api/v1/events", q, &out)
	return out, next, err
}

func (c *Client) list(ctx context.Context, path string, q url.Values, out any) (Next, error) {
	h, err := c.send(ctx, http.MethodGet, path, q, nil, out)
	if err != nil {
		return Next{}, err
	}
	return parseNext(h)
}

func (c *Client) Routes(ctx context.Context) ([]Route, error) {
	var out []Route
	err := c.do(ctx, http.MethodGet, "/api/v1/routes", nil, nil, &out)
	return out, err
}

func (c *Client) Outbox(ctx context.Context, status string, limit int) ([]OutboxRow, error) {
	rows, _, err := c.OutboxPage(ctx, status, Page{Limit: limit})
	return rows, err
}

func (c *Client) OutboxPage(ctx context.Context, status string, p Page) ([]OutboxRow, Next, error) {
	q := p.query()
	if status != "" {
		q.Set("status", status)
	}
	var out []OutboxRow
	next, err := c.list(ctx, "/api/v1/outbox", q, &out)
	return out, next, err
}

func (c *Client) RetryOutbox(ctx context.Context, id int64) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/api/v1/outbox/%d/retry", id), nil, nil, nil)
}

func (c *Client) Status(ctx context.Context) (Status, error) {
	var out Status
	err := c.do(ctx, http.MethodGet, "/api/v1/status", nil, nil, &out)
	return out, err
}

func (c *Client) do(ctx context.Context, method, path string, query url.Values, in, out any) error {
	_, err := c.send(ctx, method, path, query, in, out)
	return err
}

// send sends in (if non-nil) as JSON, decodes the response into out (if non-nil)
// and returns its header.
func (c *Client) send(ctx context.Context, method, path string, query url.Values, in, out any) (http.Header, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(b)
	}
	u := c.base + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return nil, err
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
		return nil, fmt.Errorf("cannot reach the rouse daemon at %s (is rouse serve running?): %w", c.endpoint, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		var e Error
		if json.Unmarshal(data, &e) != nil || e.Error == "" {
			e.Error = resp.Status
		}
		// The error may quote what a polled source answered.
		return nil, &APIError{Code: resp.StatusCode, Message: transition.OneLine(e.Error)}
	}
	if out == nil || len(data) == 0 {
		return resp.Header, nil
	}
	return resp.Header, json.Unmarshal(data, out)
}

func IsNotFound(err error) bool {
	var e *APIError
	return errors.As(err, &e) && e.Code == http.StatusNotFound
}
