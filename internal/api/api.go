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
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

// PolicySpec is a transition policy as users write it. Every field is
// optional so layers can stack: a watch's own policy over the config's
// defaults for its kind, over the kind's built-in defaults.
type PolicySpec struct {
	// Noisy replaces the inherited noisy field list. null inherits; [] means none.
	Noisy []string `json:"noisy"`
	// Ignore adds to the inherited filters.
	Ignore        []transition.Filter `json:"ignore,omitempty"`
	EmitInitial   *bool               `json:"emit_initial,omitempty"`
	MaxNoisyWakes *int                `json:"max_noisy_wakes,omitempty"`
	Cooldown      string              `json:"cooldown,omitempty"`
	EmitWhen      transition.Match    `json:"emit_when,omitempty"`
	SuppressWhen  transition.Match    `json:"suppress_when,omitempty"`
	AutoComplete  transition.Match    `json:"auto_complete,omitempty"`
}

// Over layers p over base.
func (p PolicySpec) Over(base PolicySpec) PolicySpec {
	out := base
	if p.Noisy != nil {
		out.Noisy = p.Noisy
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

// Policy resolves the spec into a validated engine policy. Unset fields take
// their zero value, so resolve a spec layered over complete defaults.
func (p PolicySpec) Policy() (transition.Policy, error) {
	out := transition.Policy{
		Noisy:        p.Noisy,
		Ignore:       p.Ignore,
		EmitWhen:     p.EmitWhen,
		SuppressWhen: p.SuppressWhen,
		AutoComplete: p.AutoComplete,
	}
	if p.EmitInitial != nil {
		out.EmitInitial = *p.EmitInitial
	}
	if p.MaxNoisyWakes != nil {
		out.MaxNoisyWakes = *p.MaxNoisyWakes
	}
	if p.Cooldown != "" {
		d, err := time.ParseDuration(p.Cooldown)
		if err != nil {
			return out, fmt.Errorf("cooldown: %w", err)
		}
		out.Cooldown = d
	}
	return out, out.Validate()
}

// WatchSpec registers a polled watch.
type WatchSpec struct {
	// ID is chosen by the daemon for API watches and required for config watches.
	ID string `json:"id,omitempty"`
	// Kind is github.pr, github.issue, github.run or http.json.
	Kind string `json:"kind"`
	// Ref is owner/repo#number for GitHub kinds, a URL for http.json.
	Ref    string            `json:"ref"`
	Target string            `json:"target"`
	Args   map[string]string `json:"args,omitempty"`
	// Interval between polls, such as "60s". Default 60s.
	Interval string `json:"interval,omitempty"`
	// Fields (http.json) maps field names to dot paths in the response.
	Fields map[string]string `json:"fields,omitempty"`
	// Headers (http.json) are sent with each poll. Values expand ${ENV}.
	Headers map[string]string `json:"headers,omitempty"`
	// OnceDone completes the watch at the kind's terminal state (merged or
	// closed PR, closed issue, completed run) unless the policy sets auto_complete.
	OnceDone bool       `json:"once_done,omitempty"`
	Policy   PolicySpec `json:"policy"`
}

// Watch is a registered watch.
type Watch struct {
	ID         string    `json:"id"`
	Subject    string    `json:"subject"`
	Status     string    `json:"status"`
	Origin     string    `json:"origin"`
	Spec       WatchSpec `json:"spec"`
	NextPollAt time.Time `json:"next_poll_at,omitzero"`
	LastPollAt time.Time `json:"last_poll_at,omitzero"`
	LastError  string    `json:"last_error,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// Event is one emitted transition.
type Event struct {
	ID         int64           `json:"id"`
	Subject    string          `json:"subject"`
	WatchID    string          `json:"watch_id,omitempty"`
	Route      string          `json:"route,omitempty"`
	Kind       string          `json:"kind"`
	Summary    string          `json:"summary"`
	Transition json.RawMessage `json:"transition"`
	CreatedAt  time.Time       `json:"created_at"`
}

// OutboxRow is one queued or finished wake.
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

// Route is a configured webhook route.
type Route struct {
	Name           string    `json:"name"`
	Path           string    `json:"path"`
	Targets        []string  `json:"targets"`
	Fold           bool      `json:"fold,omitempty"`
	Deliveries     int64     `json:"deliveries"`
	Duplicates     int64     `json:"duplicates"`
	LastDeliveryAt time.Time `json:"last_delivery_at,omitzero"`
}

// Status describes the running daemon.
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
}

// Error is the body of every non-2xx response.
type Error struct {
	Error string `json:"error"`
}

// Client calls the control API over a Unix socket or HTTP.
type Client struct {
	base  string
	token string
	where string // for errors: the socket path or URL
	http  *http.Client
}

// NewClient talks to baseURL with token when baseURL is set, else to the
// daemon's Unix socket.
func NewClient(baseURL, token, socket string) *Client {
	if baseURL != "" {
		return &Client{base: baseURL, token: token, where: baseURL, http: &http.Client{Timeout: 30 * time.Second}}
	}
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}}
	return &Client{base: "http://rouse", where: socket, http: &http.Client{Transport: tr, Timeout: 30 * time.Second}}
}

// APIError is a non-2xx response.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return e.Message }

// Do sends in (if non-nil) as JSON and decodes the response into out (if non-nil).
func (c *Client) Do(ctx context.Context, method, path string, query url.Values, in, out any) error {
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
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			err = uerr.Err
		}
		return fmt.Errorf("cannot reach the rouse daemon at %s (is rouse serve running?): %w", c.where, err)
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
		return &APIError{Code: resp.StatusCode, Message: e.Error}
	}
	if out == nil || len(data) == 0 {
		return nil
	}
	return json.Unmarshal(data, out)
}

// IsNotFound reports a 404 from the API.
func IsNotFound(err error) bool {
	var e *APIError
	return errors.As(err, &e) && e.Code == http.StatusNotFound
}
