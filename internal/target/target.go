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
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"text/template/parse"
	"time"
	"unicode"

	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/transition"
)

type Config struct {
	Type string `json:"type"` // exec | webhook
	// Command is the exec argv. Command[0] is a literal program. Every other
	// element is a text/template over the Envelope, such as "{{.Args.session}}"
	// or "{{.Summary}}". No shell runs.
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

// 300 attempts at the outbox's 5 minute backoff cap span about a day.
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

type Earlier struct {
	EventID int64           `json:"event_id"`
	Kind    transition.Kind `json:"kind"`
	Changed []string        `json:"changed,omitempty"`
	Summary string          `json:"summary"`
	At      time.Time       `json:"at"`
}

type Target struct {
	Name        string
	Coalesce    bool
	MaxAttempts int
	Timeout     time.Duration
	argKeys     []string
	deliver     func(ctx context.Context, payload []byte, env Envelope) error
}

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
		t.deliver, t.argKeys, err = execTarget(cfg)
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

// ValidateArgs reports an arg the target's command reads that args lacks, so
// a watch or route without it fails when it is added, not at delivery.
func (t *Target) ValidateArgs(args map[string]string) error {
	for _, key := range t.argKeys {
		if _, ok := args[key]; !ok {
			return fmt.Errorf("target %s needs arg %q", t.Name, key)
		}
	}
	return nil
}

func (t *Target) Deliver(ctx context.Context, env Envelope) error {
	payload, err := transition.Canonical(env)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, t.Timeout)
	defer cancel()
	return t.deliver(ctx, payload, env)
}

func execTarget(cfg Config) (func(context.Context, []byte, Envelope) error, []string, error) {
	if len(cfg.Command) == 0 {
		return nil, nil, errors.New("exec needs command")
	}
	if strings.Contains(cfg.Command[0], "{{") {
		return nil, nil, errors.New("command[0] must be a literal program, not a template")
	}
	argv := make([]*template.Template, len(cfg.Command))
	keys := map[string]bool{}
	for i, arg := range cfg.Command {
		tmpl, err := template.New("arg").Option("missingkey=error").Parse(arg)
		if err != nil {
			return nil, nil, fmt.Errorf("command[%d]: %w", i, err)
		}
		argv[i] = tmpl
		argKeys(tmpl.Root, keys)
	}
	deliver := func(ctx context.Context, payload []byte, env Envelope) error {
		args := make([]string, len(argv))
		for i, tmpl := range argv {
			var b strings.Builder
			if err := tmpl.Execute(&b, env); err != nil {
				return fmt.Errorf("command[%d]: %w", i, err)
			}
			args[i] = b.String()
		}
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		// One line per wake, so a command that appends stdin to a file writes JSONL.
		cmd.Stdin = bytes.NewReader(append(payload[:len(payload):len(payload)], '\n'))
		cmd.Env = append(os.Environ(), envVars(env)...)
		var out tailWriter
		cmd.Stdout, cmd.Stderr = &out, &out
		// After a timeout kill, stop waiting on pipes a grandchild still holds.
		cmd.WaitDelay = time.Second
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("%s: %w: %s", args[0], err, out.String())
		}
		return nil
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	slices.Sort(sorted)
	return deliver, sorted, nil
}

// argKeys collects the keys of every .Args.<key> a template reads.
func argKeys(node parse.Node, keys map[string]bool) {
	switch n := node.(type) {
	case *parse.ListNode:
		if n != nil {
			for _, c := range n.Nodes {
				argKeys(c, keys)
			}
		}
	case *parse.PipeNode:
		if n != nil {
			for _, c := range n.Cmds {
				argKeys(c, keys)
			}
		}
	case *parse.ActionNode:
		argKeys(n.Pipe, keys)
	case *parse.CommandNode:
		for _, a := range n.Args {
			argKeys(a, keys)
		}
	case *parse.ChainNode:
		argKeys(n.Node, keys)
	case *parse.TemplateNode:
		argKeys(n.Pipe, keys)
	case *parse.IfNode:
		argKeys(n.Pipe, keys)
		argKeys(n.List, keys)
		argKeys(n.ElseList, keys)
	case *parse.RangeNode:
		argKeys(n.Pipe, keys)
		argKeys(n.List, keys)
		argKeys(n.ElseList, keys)
	case *parse.WithNode:
		argKeys(n.Pipe, keys)
		argKeys(n.List, keys)
		argKeys(n.ElseList, keys)
	case *parse.FieldNode:
		if len(n.Ident) >= 2 && n.Ident[0] == "Args" {
			keys[n.Ident[1]] = true
		}
	}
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

// noRedirects makes a redirect a failed delivery: following one could turn
// the POST into a GET that answers 200, or carry the signature and headers
// to another origin.
var noRedirects = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func webhookTarget(cfg Config) (func(context.Context, []byte, Envelope) error, error) {
	rawURL := os.ExpandEnv(cfg.URL)
	if !strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://") {
		return nil, fmt.Errorf("webhook needs an http(s) url, got %q", redact.URL(rawURL))
	}
	shown := redact.URL(rawURL)
	urlSecrets := []string{rawURL}
	if u, err := url.Parse(rawURL); err == nil {
		urlSecrets = append(urlSecrets, u.RawQuery, u.User.String())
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
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, bytes.NewReader(payload))
		if err != nil {
			return fmt.Errorf("POST %s: bad request", shown)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "rouse")
		req.Header.Set("X-Rouse-Event", strconv.FormatInt(env.EventID, 10))
		secrets := append([]string{string(secret)}, urlSecrets...)
		for k, v := range cfg.Headers {
			v = os.ExpandEnv(v)
			req.Header.Set(k, v)
			_, credential, _ := strings.Cut(v, " ")
			secrets = append(secrets, v, credential)
		}
		if secret != nil {
			mac := hmac.New(sha256.New, secret)
			mac.Write(payload)
			req.Header.Set(sigHeader, "sha256="+hex.EncodeToString(mac.Sum(nil)))
		}
		resp, err := noRedirects.Do(req)
		if err != nil {
			var uerr *url.Error
			if errors.As(err, &uerr) {
				err = uerr.Err
			}
			return fmt.Errorf("POST %s: %s", shown, redact.Secrets(err.Error(), secrets...))
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		if resp.StatusCode/100 != 2 {
			return fmt.Errorf("POST %s: %s: %s", shown, resp.Status, redact.Secrets(tail(body), secrets...))
		}
		return nil
	}, nil
}

const tailMax = 500

// tailWriter keeps the last tailMax bytes written to it, so a chatty command
// cannot grow the daemon's memory.
type tailWriter struct {
	buf     []byte
	dropped bool
}

func (w *tailWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	if over := len(w.buf) - tailMax; over > 0 {
		w.buf = append(w.buf[:0], w.buf[over:]...)
		w.dropped = true
	}
	return len(p), nil
}

func (w *tailWriter) String() string {
	s := strings.TrimSpace(string(w.buf))
	if w.dropped {
		s = "..." + s
	}
	return s
}

func tail(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > tailMax {
		s = "..." + s[len(s)-tailMax:]
	}
	return s
}
