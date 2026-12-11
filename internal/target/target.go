// Package target delivers wakes. Core rouse has exactly two targets: exec
// (run a command) and webhook (POST JSON). Everything else, such as Orca, T3
// Code or a chat bot, is a config entry that points one of these at a tool.
package target

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"text/template"
	"time"
	"unicode"

	"github.com/chhoumann/rouse/internal/transition"
)

// Config declares a target.
type Config struct {
	Type string `json:"type"` // exec | webhook
	// Command is the exec argv. Each element is a text/template over the
	// Envelope, such as "{{.Args.session}}" or "{{.Summary}}". No shell runs.
	Command []string `json:"command"`
	// URL and Headers (both expand ${ENV}) and SecretEnv (HMAC-SHA256 signing
	// key, sent as SignatureHeader: sha256=<hex>) configure a webhook.
	URL             string            `json:"url"`
	Headers         map[string]string `json:"headers"`
	SecretEnv       string            `json:"secret_env"`
	SignatureHeader string            `json:"signature_header"`
	// Timeout bounds one delivery. Default 30s.
	Timeout string `json:"timeout"`
	// Coalesce folds a backlog for one subject into a single delivery of the
	// latest state.
	Coalesce bool `json:"coalesce"`
	// MaxAttempts before a wake is marked dead. Default 300.
	MaxAttempts int `json:"max_attempts"`
}

// Defaults. A wake is one short command or POST, so 30s is far above normal
// and keeps a hung target from holding a delivery lease for long. 300
// attempts at the outbox's 5 minute backoff cap span about a day, so a wake
// outlives a laptop asleep overnight.
const (
	DefaultTimeout     = 30 * time.Second
	DefaultMaxAttempts = 300
)

// Envelope is what a target receives: the latest transition plus any earlier
// ones coalesced into this delivery.
type Envelope struct {
	EventID int64             `json:"event_id"`
	Subject string            `json:"subject"`
	WatchID string            `json:"watch_id,omitempty"`
	Route   string            `json:"route,omitempty"`
	Target  string            `json:"target"`
	Args    map[string]string `json:"args,omitempty"`
	Summary string            `json:"summary"`
	Count   int               `json:"count"`
	transition.Transition
	Coalesced []Earlier `json:"coalesced,omitempty"`
}

// Earlier summarizes a transition folded into a later delivery.
type Earlier struct {
	EventID int64           `json:"event_id"`
	Kind    transition.Kind `json:"kind"`
	Changed []string        `json:"changed,omitempty"`
	Summary string          `json:"summary"`
	At      time.Time       `json:"at"`
}

// Target is a configured destination.
type Target struct {
	Name        string
	Coalesce    bool
	MaxAttempts int
	Timeout     time.Duration
	deliver     func(ctx context.Context, payload []byte, env Envelope) error
}

// New validates cfg and builds the target.
func New(name string, cfg Config) (*Target, error) {
	t := &Target{Name: name, Coalesce: cfg.Coalesce, MaxAttempts: cfg.MaxAttempts, Timeout: DefaultTimeout}
	if t.MaxAttempts == 0 {
		t.MaxAttempts = DefaultMaxAttempts
	}
	if t.MaxAttempts < 0 {
		return nil, errors.New("max_attempts must be positive")
	}
	if cfg.Timeout != "" {
		d, err := time.ParseDuration(cfg.Timeout)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("timeout: want a positive duration, got %q", cfg.Timeout)
		}
		t.Timeout = d
	}
	var err error
	switch cfg.Type {
	case "exec":
		t.deliver, err = execTarget(cfg)
	case "webhook":
		t.deliver, err = webhookTarget(cfg)
	default:
		err = fmt.Errorf("type must be exec or webhook, got %q", cfg.Type)
	}
	if err != nil {
		return nil, err
	}
	return t, nil
}

// Deliver sends env, bounded by the target's timeout.
func (t *Target) Deliver(ctx context.Context, env Envelope) error {
	payload, err := transition.Canonical(env)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, t.Timeout)
	defer cancel()
	return t.deliver(ctx, payload, env)
}

func execTarget(cfg Config) (func(context.Context, []byte, Envelope) error, error) {
	if len(cfg.Command) == 0 {
		return nil, errors.New("exec needs command")
	}
	argv := make([]*template.Template, len(cfg.Command))
	for i, arg := range cfg.Command {
		tmpl, err := template.New("arg").Option("missingkey=error").Parse(arg)
		if err != nil {
			return nil, fmt.Errorf("command[%d]: %w", i, err)
		}
		argv[i] = tmpl
	}
	return func(ctx context.Context, payload []byte, env Envelope) error {
		args := make([]string, len(argv))
		for i, tmpl := range argv {
			var b strings.Builder
			if err := tmpl.Execute(&b, env); err != nil {
				return fmt.Errorf("command[%d]: %w", i, err)
			}
			args[i] = b.String()
		}
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		cmd.Stdin = bytes.NewReader(payload)
		cmd.Env = append(os.Environ(), envVars(env)...)
		// After a timeout kill, stop waiting on pipes a grandchild still holds.
		cmd.WaitDelay = time.Second
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s: %w: %s", args[0], err, tail(out))
		}
		return nil
	}, nil
}

func envVars(env Envelope) []string {
	vars := []string{
		"ROUSE_EVENT_ID=" + strconv.FormatInt(env.EventID, 10),
		"ROUSE_SUBJECT=" + env.Subject,
		"ROUSE_WATCH_ID=" + env.WatchID,
		"ROUSE_ROUTE=" + env.Route,
		"ROUSE_TARGET=" + env.Target,
		"ROUSE_KIND=" + string(env.Kind),
		"ROUSE_COUNT=" + strconv.Itoa(env.Count),
		"ROUSE_SUMMARY=" + env.Summary,
	}
	for k, v := range env.Args {
		vars = append(vars, "ROUSE_ARG_"+envName(k)+"="+v)
	}
	return vars
}

func envName(s string) string {
	return strings.Map(func(r rune) rune {
		if r < unicode.MaxASCII && (unicode.IsLetter(r) || unicode.IsDigit(r)) {
			return unicode.ToUpper(r)
		}
		return '_'
	}, s)
}

func webhookTarget(cfg Config) (func(context.Context, []byte, Envelope) error, error) {
	url := os.ExpandEnv(cfg.URL)
	if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
		return nil, fmt.Errorf("webhook needs an http(s) url, got %q", url)
	}
	var secret []byte
	if cfg.SecretEnv != "" {
		if secret = []byte(os.Getenv(cfg.SecretEnv)); len(secret) == 0 {
			return nil, fmt.Errorf("secret: $%s is empty", cfg.SecretEnv)
		}
	}
	sigHeader := cfg.SignatureHeader
	if sigHeader == "" {
		sigHeader = "X-Rouse-Signature"
	}
	return func(ctx context.Context, payload []byte, env Envelope) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "rouse")
		req.Header.Set("X-Rouse-Event", strconv.FormatInt(env.EventID, 10))
		for k, v := range cfg.Headers {
			req.Header.Set(k, os.ExpandEnv(v))
		}
		if secret != nil {
			mac := hmac.New(sha256.New, secret)
			mac.Write(payload)
			req.Header.Set(sigHeader, "sha256="+hex.EncodeToString(mac.Sum(nil)))
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		if resp.StatusCode/100 != 2 {
			return fmt.Errorf("POST: %s: %s", resp.Status, tail(body))
		}
		return nil
	}, nil
}

// tail keeps the end of command output, where the error usually is.
func tail(b []byte) string {
	const max = 500
	s := strings.TrimSpace(string(b))
	if len(s) > max {
		s = "..." + s[len(s)-max:]
	}
	return s
}
