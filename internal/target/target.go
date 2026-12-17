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
	"maps"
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
	// or "{{.Summary}}". No shell runs. A watch or route must set every arg the
	// templates read on the path its args take. Read an optional arg with
	// index, as in {{with index .Args "quiet"}}-q{{end}}.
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
	argv        []*template.Template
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
		t.deliver, t.argv, err = execTarget(name, cfg)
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

// ValidateArgs runs the command's templates on args the way Deliver does, so
// a watch or route missing an arg they read (or misspelling an Envelope field)
// fails when it is added, not at delivery. State and Before are populated with
// placeholders for the keys each template reads so runtime-only lookups do not
// fail or short-circuit before .Args is checked.
func (t *Target) ValidateArgs(args map[string]string) error {
	return validateArgs(t.Name, t.argv, args)
}

func validateArgs(name string, argv []*template.Template, args map[string]string) error {
	for i, tmpl := range argv {
		dummy := statePlaceholder(tmpl.Tree.Root)
		data := Envelope{Args: args, Transition: transition.Transition{State: dummy, Before: dummy}}
		if err := tmpl.Execute(io.Discard, data); err != nil &&
			(strings.Contains(err.Error(), "map has no entry for key") || strings.Contains(err.Error(), "can't evaluate field")) {
			return fmt.Errorf("target %s: command[%d]: %w", name, i, err)
		}
	}
	return nil
}

func statePlaceholder(root *parse.ListNode) map[string]any {
	m := map[string]any{}
	if root == nil {
		return m
	}
	var addPath func(dst map[string]any, parts []string)
	addPath = func(dst map[string]any, parts []string) {
		if len(parts) == 0 {
			return
		}
		k := parts[0]
		if len(parts) == 1 {
			if _, exists := dst[k]; !exists {
				dst[k] = nil
			}
			return
		}
		sub, ok := dst[k].(map[string]any)
		if !ok {
			sub = map[string]any{}
			dst[k] = sub
		}
		addPath(sub, parts[1:])
	}
	var walk func(parse.Node)
	walkBranch := func(b parse.BranchNode) {
		walk(b.Pipe)
		walk(b.List)
		if b.ElseList != nil {
			walk(b.ElseList)
		}
	}
	walk = func(n parse.Node) {
		switch n := n.(type) {
		case *parse.ListNode:
			for _, child := range n.Nodes {
				walk(child)
			}
		case *parse.ActionNode:
			walk(n.Pipe)
		case *parse.PipeNode:
			for _, decl := range n.Decl {
				walk(decl)
			}
			for _, cmd := range n.Cmds {
				walk(cmd)
			}
		case *parse.CommandNode:
			for _, arg := range n.Args {
				walk(arg)
			}
		case *parse.IfNode:
			walkBranch(n.BranchNode)
		case *parse.RangeNode:
			walkBranch(n.BranchNode)
		case *parse.WithNode:
			walkBranch(n.BranchNode)
		case *parse.FieldNode:
			if len(n.Ident) >= 2 && (n.Ident[0] == "State" || n.Ident[0] == "Before") {
				addPath(m, n.Ident[1:])
			} else if len(n.Ident) >= 1 {
				addPath(m, n.Ident)
			}
		case *parse.ChainNode:
			walk(n.Node)
			if len(n.Field) >= 1 {
				addPath(m, n.Field)
			}
		case *parse.VariableNode:
			if len(n.Ident) >= 2 {
				addPath(m, n.Ident[1:])
			}
		case *parse.StringNode:
			addPath(m, []string{n.Text})
		}
	}
	walk(root)
	return m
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

// errorRenderEnvelope returns a shallow copy of env whose State and Before
// maps preserve every existing key while filling missing keys referenced by
// root with "" so kind:"error" deliveries render empty strings instead of
// failing with missingkey=error or printing "<no value>".
func errorRenderEnvelope(env Envelope, root *parse.ListNode) Envelope {
	env.State = fillMissingState(env.State, root, "State")
	env.Before = fillMissingState(env.Before, root, "Before")
	return env
}

func fillMissingState(existing map[string]any, root *parse.ListNode, field string) map[string]any {
	out := maps.Clone(existing)
	if root == nil {
		return out
	}
	ensureMap := func() map[string]any {
		if out == nil {
			out = map[string]any{}
		}
		return out
	}
	var addPath func(dst map[string]any, parts []string)
	addPath = func(dst map[string]any, parts []string) {
		if len(parts) == 0 {
			return
		}
		k := parts[0]
		if len(parts) == 1 {
			if _, exists := dst[k]; !exists {
				dst[k] = ""
			}
			return
		}
		existingVal, exists := dst[k]
		if exists {
			sub, ok := existingVal.(map[string]any)
			if !ok {
				return
			}
			cloned := maps.Clone(sub)
			dst[k] = cloned
			addPath(cloned, parts[1:])
			return
		}
		sub := map[string]any{}
		dst[k] = sub
		addPath(sub, parts[1:])
	}
	bound := map[string]bool{}
	var walk func(parse.Node)
	walkBranch := func(b parse.BranchNode) {
		walk(b.Pipe)
		walk(b.List)
		if b.ElseList != nil {
			walk(b.ElseList)
		}
	}
	walk = func(n parse.Node) {
		switch n := n.(type) {
		case *parse.ListNode:
			for _, child := range n.Nodes {
				walk(child)
			}
		case *parse.ActionNode:
			walk(n.Pipe)
		case *parse.PipeNode:
			if len(n.Decl) == 1 && len(n.Cmds) == 1 && len(n.Cmds[0].Args) == 1 {
				if fn, ok := n.Cmds[0].Args[0].(*parse.FieldNode); ok && len(fn.Ident) == 1 && fn.Ident[0] == field {
					bound[n.Decl[0].Ident[0]] = true
				}
			}
			for _, cmd := range n.Cmds {
				walk(cmd)
			}
		case *parse.CommandNode:
			for _, arg := range n.Args {
				walk(arg)
			}
		case *parse.IfNode:
			walkBranch(n.BranchNode)
		case *parse.RangeNode:
			walkBranch(n.BranchNode)
		case *parse.WithNode:
			walkBranch(n.BranchNode)
		case *parse.FieldNode:
			if len(n.Ident) >= 2 && n.Ident[0] == field {
				addPath(ensureMap(), n.Ident[1:])
			}
		case *parse.VariableNode:
			if len(n.Ident) >= 2 && bound[n.Ident[0]] {
				addPath(ensureMap(), n.Ident[1:])
			}
		case *parse.ChainNode:
			walk(n.Node)
			if len(n.Field) >= 1 {
				switch inner := n.Node.(type) {
				case *parse.FieldNode:
					if len(inner.Ident) == 1 && inner.Ident[0] == field {
						addPath(ensureMap(), n.Field)
					}
				case *parse.VariableNode:
					if len(inner.Ident) == 1 && bound[inner.Ident[0]] {
						addPath(ensureMap(), n.Field)
					}
				}
			}
		}
	}
	walk(root)
	return out
}

func execTarget(name string, cfg Config) (func(context.Context, []byte, Envelope) error, []*template.Template, error) {
	if len(cfg.Command) == 0 {
		return nil, nil, errors.New("exec needs command")
	}
	if strings.Contains(cfg.Command[0], "{{") {
		return nil, nil, errors.New("command[0] must be a literal program, not a template")
	}
	argv := make([]*template.Template, len(cfg.Command))
	errorArgv := make([]*template.Template, len(cfg.Command))
	for i, arg := range cfg.Command {
		tmpl, err := template.New("arg").Option("missingkey=error").Parse(arg)
		if err != nil {
			return nil, nil, fmt.Errorf("command[%d]: %w", i, err)
		}
		clone, err := tmpl.Clone()
		if err != nil {
			return nil, nil, fmt.Errorf("command[%d]: %w", i, err)
		}
		clone.Option("missingkey=zero")
		dummy := statePlaceholder(tmpl.Tree.Root)
		data := Envelope{Transition: transition.Transition{State: dummy, Before: dummy}}
		if err := clone.Execute(io.Discard, data); err != nil && strings.Contains(err.Error(), "can't evaluate field") {
			return nil, nil, fmt.Errorf("command[%d]: %w", i, err)
		}
		argv[i] = tmpl
		errorArgv[i] = clone
	}
	deliver := func(ctx context.Context, payload []byte, env Envelope) error {
		if env.Kind == transition.Error {
			if err := validateArgs(name, argv, env.Args); err != nil {
				return err
			}
		}
		args := make([]string, len(argv))
		for i, tmpl := range argv {
			var b strings.Builder
			if env.Kind == transition.Error {
				if err := errorArgv[i].Execute(&b, errorRenderEnvelope(env, tmpl.Tree.Root)); err != nil {
					return fmt.Errorf("command[%d]: %w", i, err)
				}
			} else if err := tmpl.Execute(&b, env); err != nil {
				return fmt.Errorf("command[%d]: %w", i, err)
			}
			args[i] = noNUL(b.String())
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
	return deliver, argv, nil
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
	for i, kv := range vars {
		vars[i] = noNUL(kv)
	}
	return vars
}

// noNUL drops the NUL bytes the OS refuses in an argument or environment
// variable, where watched data, such as a JSON key, can carry them.
func noNUL(s string) string { return strings.ReplaceAll(s, "\x00", "") }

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

// ExpandEnv expands ${VAR} and $VAR references in s from the process
// environment and fails if any referenced variable is unset.
func ExpandEnv(s string) (string, error) {
	var missing string
	out := os.Expand(s, func(name string) string {
		v, ok := os.LookupEnv(name)
		if !ok {
			if missing == "" {
				missing = name
			}
			return ""
		}
		return v
	})
	if missing != "" {
		return "", fmt.Errorf("unset environment variable $%s", missing)
	}
	return out, nil
}

func webhookTarget(cfg Config) (func(context.Context, []byte, Envelope) error, error) {
	rawURL, err := ExpandEnv(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("url: %w", err)
	}
	if !strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://") {
		return nil, fmt.Errorf("webhook needs an http(s) url, got %q", redact.URL(rawURL))
	}
	shown := redact.URL(rawURL)
	headers := make(http.Header, len(cfg.Headers))
	for k, v := range cfg.Headers {
		val, err := ExpandEnv(v)
		if err != nil {
			return nil, fmt.Errorf("header %s: %w", k, err)
		}
		headers.Set(k, val)
	}
	var secret []byte
	if cfg.SecretEnv != "" {
		if secret = []byte(os.Getenv(cfg.SecretEnv)); len(secret) == 0 {
			return nil, fmt.Errorf("secret: $%s is empty", cfg.SecretEnv)
		}
	}
	secrets := append([]string{string(secret)}, redact.URLSecrets(rawURL)...)
	secrets = append(secrets, redact.HeaderSecrets(headers)...)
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
		for k, vs := range headers {
			req.Header[k] = slices.Clone(vs)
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
