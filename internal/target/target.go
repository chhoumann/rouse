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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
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

// InlineWebhookName is the built-in outbox target name for per-watch inline
// HTTP webhook callbacks. User-defined target names starting with "@" are
// rejected so they cannot collide with built-in targets.
const InlineWebhookName = "@webhook"

// WebhookSpec configures an inline per-watch HTTP webhook callback delivered
// through the outbox. Raw secrets are never stored in WebhookSpec; Bearer,
// SecretHeaders, and Secret hold secret references ("env:VAR" or
// "file:/abs/path") that are resolved at delivery time.
type WebhookSpec struct {
	URL             string            `json:"url"`
	Method          string            `json:"method,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	Bearer          string            `json:"bearer,omitempty"`
	SecretHeaders   map[string]string `json:"secret_headers,omitempty"`
	Secret          string            `json:"secret,omitempty"`
	SignatureHeader string            `json:"signature_header,omitempty"`
	Body            json.RawMessage   `json:"body,omitempty"`
	ExpireBody      json.RawMessage   `json:"expire_body,omitempty"`
}

// 300 attempts at the outbox's 5 minute backoff cap span about a day.
const (
	DefaultTimeout     = 30 * time.Second
	DefaultMaxAttempts = 300
	// maxSecretFileBytes matches standard HTTP header limits so a misconfigured
	// file: secret ref cannot pull an unbounded file into memory.
	maxSecretFileBytes = 64 << 10
)

// Envelope is what a target receives: the latest transition plus any earlier
// ones coalesced into this delivery.
type Envelope struct {
	EventID int64             `json:"event_id"`
	Subject string            `json:"subject"`
	WatchID string            `json:"watch_id,omitempty"`
	Ref     string            `json:"ref,omitempty"`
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
		lenientState := env.Kind == transition.Error || env.Kind == transition.Expired
		if lenientState {
			if err := validateArgs(name, argv, env.Args); err != nil {
				return err
			}
		}
		args := make([]string, len(argv))
		for i, tmpl := range argv {
			var b strings.Builder
			if lenientState {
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
		"ROUSE_REF=" + env.Ref,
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

// ParseSecretRef parses a secret reference of the form "env:VAR_NAME" or
// "file:/abs/path".
func ParseSecretRef(ref string) (kind, loc string, err error) {
	kind, loc, found := strings.Cut(ref, ":")
	if !found {
		return "", "", fmt.Errorf("invalid secret ref %q: want env:VAR or file:/abs/path", ref)
	}
	switch kind {
	case "env":
		if !isValidEnvName(loc) {
			return "", "", fmt.Errorf("invalid env secret ref %q: invalid environment variable name %q", ref, loc)
		}
		return kind, loc, nil
	case "file":
		if loc == "" || strings.ContainsRune(loc, '\x00') || !filepath.IsAbs(loc) {
			return "", "", fmt.Errorf("invalid file secret ref %q: want an absolute file path", ref)
		}
		return kind, loc, nil
	default:
		return "", "", fmt.Errorf("invalid secret ref %q: want env:VAR or file:/abs/path", ref)
	}
}

// ResolveSecretRef resolves an "env:VAR_NAME" or "file:/abs/path" secret
// reference from the process environment or filesystem.
func ResolveSecretRef(ref string) (string, error) {
	kind, loc, err := ParseSecretRef(ref)
	if err != nil {
		return "", err
	}
	switch kind {
	case "env":
		val, ok := os.LookupEnv(loc)
		if !ok || val == "" {
			return "", fmt.Errorf("secret ref %q: $%s is unset or empty", ref, loc)
		}
		return val, nil
	case "file":
		info, err := os.Stat(loc)
		if err != nil {
			return "", fmt.Errorf("secret ref %q: %w", ref, err)
		}
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("secret ref %q: not a regular file", ref)
		}
		f, err := os.Open(loc)
		if err != nil {
			return "", fmt.Errorf("secret ref %q: %w", ref, err)
		}
		defer f.Close()
		data, err := io.ReadAll(io.LimitReader(f, maxSecretFileBytes+1))
		if err != nil {
			return "", fmt.Errorf("secret ref %q: %w", ref, err)
		}
		if len(data) > maxSecretFileBytes {
			return "", fmt.Errorf("secret ref %q: exceeds %d bytes", ref, maxSecretFileBytes)
		}
		val := strings.TrimRight(string(data), "\r\n")
		if val == "" {
			return "", fmt.Errorf("secret ref %q: file is empty", ref)
		}
		return val, nil
	default:
		return "", fmt.Errorf("invalid secret ref %q", ref)
	}
}

func isValidEnvName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return false
		}
		if !isAlpha && !isDigit {
			return false
		}
	}
	return true
}

// isValidHeaderName checks RFC 7230 token characters for HTTP header field names.
func isValidHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= 0x20 || c >= 0x7f || strings.ContainsRune(`()<>@,;:\"/[]?={}`, rune(c)) {
			return false
		}
	}
	return true
}

func hasHeaderControlChar(s string) bool {
	return strings.ContainsAny(s, "\r\n\x00")
}

var forbiddenStaticWebhookHeaders = map[string]bool{
	"Authorization":       true,
	"Proxy-Authorization": true,
	"Cookie":              true,
}

var reservedRouseWebhookHeaders = map[string]bool{
	"Idempotency-Key":  true,
	"X-Rouse-Event":    true,
	"X-Rouse-Kind":     true,
	"X-Rouse-Watch-Id": true,
	"X-Rouse-Ref":      true,
}

// NormalizeAndValidateWebhookSpec validates and normalizes an inline webhook
// spec. When resolveSecrets is true, it also checks that every referenced env
// var or secret file currently resolves to a non-empty value without storing
// the resolved values in spec.
func NormalizeAndValidateWebhookSpec(spec *WebhookSpec, resolveSecrets bool) error {
	if spec == nil {
		return errors.New("webhook spec is required")
	}
	u, err := url.Parse(spec.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Opaque != "" {
		return fmt.Errorf("webhook url must be an http(s) URL, got %q", redact.URL(spec.URL))
	}
	if u.User != nil {
		return errors.New("webhook url must not contain embedded credentials; use bearer or secret_headers")
	}
	method := strings.ToUpper(strings.TrimSpace(spec.Method))
	if method == "" {
		method = http.MethodPost
	}
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
		spec.Method = method
	default:
		return fmt.Errorf("webhook method must be POST, PUT, or PATCH, got %q", spec.Method)
	}

	seenHeaders := map[string]bool{}
	for name, val := range spec.Headers {
		if !isValidHeaderName(name) {
			return fmt.Errorf("webhook header: invalid name %q", name)
		}
		if hasHeaderControlChar(val) {
			return fmt.Errorf("webhook header %s: value contains control characters", name)
		}
		canon := http.CanonicalHeaderKey(name)
		if forbiddenStaticWebhookHeaders[canon] {
			return fmt.Errorf("webhook header %s cannot be set directly; use bearer or secret_headers with a secret ref (env:VAR or file:/abs/path)", name)
		}
		if reservedRouseWebhookHeaders[canon] {
			return fmt.Errorf("webhook header %s is reserved by rouse", name)
		}
		if seenHeaders[canon] {
			return fmt.Errorf("webhook header %s is duplicated", name)
		}
		seenHeaders[canon] = true
	}

	if spec.Bearer != "" {
		if _, _, err := ParseSecretRef(spec.Bearer); err != nil {
			return fmt.Errorf("webhook bearer: %w", err)
		}
		if resolveSecrets {
			val, err := ResolveSecretRef(spec.Bearer)
			if err != nil {
				return fmt.Errorf("webhook bearer: %w", err)
			}
			if hasHeaderControlChar(val) {
				return errors.New("webhook bearer: resolved secret contains control characters")
			}
		}
		seenHeaders["Authorization"] = true
	}

	for name, ref := range spec.SecretHeaders {
		if !isValidHeaderName(name) {
			return fmt.Errorf("webhook secret_header: invalid name %q", name)
		}
		canon := http.CanonicalHeaderKey(name)
		if reservedRouseWebhookHeaders[canon] {
			return fmt.Errorf("webhook secret_header %s is reserved by rouse", name)
		}
		if seenHeaders[canon] {
			return fmt.Errorf("webhook secret_header %s conflicts with another header", name)
		}
		if _, _, err := ParseSecretRef(ref); err != nil {
			return fmt.Errorf("webhook secret_header %s: %w", name, err)
		}
		if resolveSecrets {
			val, err := ResolveSecretRef(ref)
			if err != nil {
				return fmt.Errorf("webhook secret_header %s: %w", name, err)
			}
			if hasHeaderControlChar(val) {
				return fmt.Errorf("webhook secret_header %s: resolved secret contains control characters", name)
			}
		}
		seenHeaders[canon] = true
	}

	if spec.SignatureHeader != "" {
		if !isValidHeaderName(spec.SignatureHeader) {
			return fmt.Errorf("webhook signature_header: invalid name %q", spec.SignatureHeader)
		}
		if spec.Secret == "" {
			return errors.New("webhook signature_header requires secret")
		}
	}
	sigHeader := spec.SignatureHeader
	if sigHeader == "" {
		sigHeader = "X-Rouse-Signature"
	}
	if spec.Secret != "" {
		if seenHeaders[http.CanonicalHeaderKey(sigHeader)] {
			return fmt.Errorf("webhook header %s conflicts with signature header", sigHeader)
		}
		if _, _, err := ParseSecretRef(spec.Secret); err != nil {
			return fmt.Errorf("webhook secret: %w", err)
		}
		if resolveSecrets {
			if _, err := ResolveSecretRef(spec.Secret); err != nil {
				return fmt.Errorf("webhook secret: %w", err)
			}
		}
	}

	var bodyErr error
	if spec.Body, bodyErr = validateWebhookJSONBody("webhook body", spec.Body); bodyErr != nil {
		return bodyErr
	}
	if spec.ExpireBody, bodyErr = validateWebhookJSONBody("webhook expire_body", spec.ExpireBody); bodyErr != nil {
		return bodyErr
	}
	return nil
}

func validateWebhookJSONBody(label string, raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	if !json.Valid(trimmed) {
		return nil, fmt.Errorf("%s must be valid JSON", label)
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, trimmed); err != nil {
		return nil, fmt.Errorf("%s: %w", label, err)
	}
	return json.RawMessage(compacted.Bytes()), nil
}

// renderWebhookBody returns the JSON bytes for a custom webhook body template,
// safely interpolating standard rouse delivery metadata placeholders inside
// JSON string leaf values while preserving JSON validity and number precision.
func renderWebhookBody(raw json.RawMessage, env Envelope, deliveryID string) ([]byte, error) {
	if !bytes.Contains(raw, []byte("{{")) {
		return raw, nil
	}
	at := ""
	if !env.At.IsZero() {
		utc := env.At.UTC()
		if utc.Nanosecond() == 0 {
			at = utc.Format(time.RFC3339)
		} else {
			at = utc.Format(time.RFC3339Nano)
		}
	}
	repl := strings.NewReplacer(
		"{{delivery_id}}", deliveryID,
		"{{event_id}}", strconv.FormatInt(env.EventID, 10),
		"{{watch_id}}", env.WatchID,
		"{{ref}}", env.Ref,
		"{{subject}}", env.Subject,
		"{{kind}}", string(env.Kind),
		"{{summary}}", env.Summary,
		"{{at}}", at,
	)
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("webhook body: %w", err)
	}
	var walk func(v any) any
	walk = func(v any) any {
		switch x := v.(type) {
		case string:
			return repl.Replace(x)
		case []any:
			for i, item := range x {
				x[i] = walk(item)
			}
			return x
		case map[string]any:
			for k, item := range x {
				x[k] = walk(item)
			}
			return x
		default:
			return v
		}
	}
	doc = walk(doc)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, fmt.Errorf("webhook body: %w", err)
	}
	rendered := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if !json.Valid(rendered) {
		return nil, errors.New("webhook body: rendered payload is not valid JSON")
	}
	return rendered, nil
}

type webhookRequest struct {
	rawURL     string
	method     string
	headers    http.Header
	secret     []byte
	sigHeader  string
	customBody []byte
	secrets    []string
}

func idempotencyKey(env Envelope) string {
	switch {
	case env.WatchID != "":
		return fmt.Sprintf("rouse:%s:%d:%s", env.WatchID, env.EventID, env.Target)
	case env.Route != "":
		return fmt.Sprintf("rouse:%s:%d:%s", env.Route, env.EventID, env.Target)
	default:
		return fmt.Sprintf("rouse:%d:%s", env.EventID, env.Target)
	}
}

func sendWebhook(ctx context.Context, cfg webhookRequest, payload []byte, env Envelope) error {
	method := cfg.method
	if method == "" {
		method = http.MethodPost
	}
	body := payload
	if len(cfg.customBody) > 0 {
		body = cfg.customBody
	}
	shown := redact.URL(cfg.rawURL)
	req, err := http.NewRequestWithContext(ctx, method, cfg.rawURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("%s %s: bad request", method, shown)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "rouse")
	req.Header.Set("X-Rouse-Event", strconv.FormatInt(env.EventID, 10))
	req.Header.Set("Idempotency-Key", idempotencyKey(env))
	if env.Kind != "" {
		req.Header.Set("X-Rouse-Kind", string(env.Kind))
	}
	if env.WatchID != "" {
		req.Header.Set("X-Rouse-Watch-ID", env.WatchID)
	}
	if env.Ref != "" {
		req.Header.Set("X-Rouse-Ref", env.Ref)
	}
	for k, vs := range cfg.headers {
		req.Header[k] = slices.Clone(vs)
	}
	sigHeader := cfg.sigHeader
	if sigHeader == "" {
		sigHeader = "X-Rouse-Signature"
	}
	if len(cfg.secret) > 0 {
		mac := hmac.New(sha256.New, cfg.secret)
		mac.Write(body)
		req.Header.Set(sigHeader, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	resp, err := noRedirects.Do(req)
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			err = uerr.Err
		}
		return fmt.Errorf("%s %s: %s", method, shown, redact.Secrets(err.Error(), cfg.secrets...))
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s: %s: %s", method, shown, resp.Status, redact.Secrets(tail(respBody), cfg.secrets...))
	}
	return nil
}

// DeliverWebhook resolves secret references from spec at delivery time and
// sends the HTTP callback using rouse's standard webhook transport, timeout,
// HMAC-SHA256 signing, deterministic Idempotency-Key, and error redaction.
func DeliverWebhook(ctx context.Context, spec WebhookSpec, env Envelope) error {
	if err := NormalizeAndValidateWebhookSpec(&spec, false); err != nil {
		return err
	}
	headers := make(http.Header, len(spec.Headers)+len(spec.SecretHeaders)+1)
	for k, v := range spec.Headers {
		headers.Set(k, v)
	}
	var secrets []string
	if spec.Bearer != "" {
		tok, err := ResolveSecretRef(spec.Bearer)
		if err != nil {
			return fmt.Errorf("webhook bearer: %w", err)
		}
		if hasHeaderControlChar(tok) {
			return errors.New("webhook bearer: resolved secret contains control characters")
		}
		headers.Set("Authorization", "Bearer "+tok)
		secrets = append(secrets, tok)
	}
	for k, ref := range spec.SecretHeaders {
		val, err := ResolveSecretRef(ref)
		if err != nil {
			return fmt.Errorf("webhook secret_header %s: %w", k, err)
		}
		if hasHeaderControlChar(val) {
			return fmt.Errorf("webhook secret_header %s: resolved secret contains control characters", k)
		}
		headers.Set(k, val)
		secrets = append(secrets, val)
	}
	var secret []byte
	if spec.Secret != "" {
		val, err := ResolveSecretRef(spec.Secret)
		if err != nil {
			return fmt.Errorf("webhook secret: %w", err)
		}
		secret = []byte(val)
		secrets = append(secrets, val)
	}
	secrets = append(secrets, redact.URLSecrets(spec.URL)...)
	secrets = append(secrets, redact.HeaderSecrets(headers)...)

	var customBody []byte
	selectedBody := spec.Body
	if env.Kind == transition.Expired && len(spec.ExpireBody) > 0 {
		selectedBody = spec.ExpireBody
	}
	var payload []byte
	if len(selectedBody) > 0 {
		var err error
		customBody, err = renderWebhookBody(selectedBody, env, idempotencyKey(env))
		if err != nil {
			return err
		}
	} else {
		var err error
		payload, err = transition.Canonical(env)
		if err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()
	return sendWebhook(ctx, webhookRequest{
		rawURL:     spec.URL,
		method:     spec.Method,
		headers:    headers,
		secret:     secret,
		sigHeader:  spec.SignatureHeader,
		customBody: customBody,
		secrets:    secrets,
	}, payload, env)
}

func webhookTarget(cfg Config) (func(context.Context, []byte, Envelope) error, error) {
	rawURL, err := ExpandEnv(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("url: %w", err)
	}
	if !strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://") {
		return nil, fmt.Errorf("webhook needs an http(s) url, got %q", redact.URL(rawURL))
	}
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
	req := webhookRequest{
		rawURL:    rawURL,
		method:    http.MethodPost,
		headers:   headers,
		secret:    secret,
		sigHeader: cfg.SignatureHeader,
		secrets:   secrets,
	}
	return func(ctx context.Context, payload []byte, env Envelope) error {
		return sendWebhook(ctx, req, payload, env)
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
