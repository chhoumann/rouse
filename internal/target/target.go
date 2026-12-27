// Package target delivers wakes. Core rouse has exactly two targets: exec
// (run a command) and webhook (POST JSON). Everything else, such as Orca, T3
// Code or a chat bot, is a config entry that points one of these at a tool.
package target

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"text/template"
	"text/template/parse"
	"time"
	"unicode"

	"github.com/chhoumann/rouse/internal/diagnostic"
	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/trace"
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
	// URL or URLPrefix (mutually exclusive; both expand ${ENV}), Method
	// (POST/PUT/PATCH, default POST), Headers (expand ${ENV}), Bearer /
	// SecretHeaders / Secret (secret refs: env:VAR or file:/abs/path), and
	// SecretEnv (HMAC-SHA256 signing key, sent as SignatureHeader: sha256=<hex>)
	// configure a webhook target.
	URL             string            `json:"url"`
	URLPrefix       string            `json:"url_prefix"`
	Method          string            `json:"method"`
	Headers         map[string]string `json:"headers"`
	Bearer          string            `json:"bearer"`
	SecretHeaders   map[string]string `json:"secret_headers"`
	Secret          string            `json:"secret"`
	SecretEnv       string            `json:"secret_env"`
	SignatureHeader string            `json:"signature_header"`
	DeliveryConfig
	// Coalesce folds a backlog for one subject into a single delivery of the
	// latest state.
	Coalesce bool `json:"coalesce"`
	// PermanentExitCodes are the exit codes with which an exec command says that
	// no later attempt can succeed. The wake is marked dead at once.
	PermanentExitCodes []int `json:"permanent_exit_codes"`
	// UnwatchExitCodes are permanent too, and say that the recipient is gone for
	// good. The wake of a watch added through the API that wakes nothing else is
	// dropped instead, and the watch is unwatched.
	UnwatchExitCodes []int `json:"unwatch_exit_codes"`
}

// InlineWebhookName is the reserved built-in outbox target name for standalone
// inline HTTP webhook callbacks (those not bound to a named webhook target).
const InlineWebhookName = "@webhook"

// WebhookSpec configures a per-watch HTTP webhook callback delivered through
// the outbox. When Target is set, credentials come strictly from that
// operator-configured webhook target; otherwise (operator config watches or
// allowlisted unauthenticated inline webhooks), URL is delivered directly.
// Raw secrets are never stored in WebhookSpec; Bearer, SecretHeaders, and
// Secret hold secret references ("env:VAR" or "file:/abs/path") resolved at
// delivery time.
type WebhookSpec struct {
	Target          string            `json:"target,omitempty"`
	URL             string            `json:"url,omitempty"`
	Method          string            `json:"method,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	Bearer          string            `json:"bearer,omitempty"`
	SecretHeaders   map[string]string `json:"secret_headers,omitempty"`
	Secret          string            `json:"secret,omitempty"`
	SignatureHeader string            `json:"signature_header,omitempty"`
	Body            json.RawMessage   `json:"body,omitempty"`
	ExpireBody      json.RawMessage   `json:"expire_body,omitempty"`
}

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

// Hop is one delivery as its trace sees it. It travels in the context and not in
// the Envelope, whose fields and methods command templates can read.
type Hop struct {
	// Trace is the span of the delivery, which the receiver becomes a child of. A
	// webhook gets it as traceparent and a command as $TRACEPARENT.
	Trace trace.Context
	// HTTPStatus is set to the status a webhook answers with.
	HTTPStatus int
	// RetryAfter is set when a webhook refuses a wake and says when to try again.
	RetryAfter *RetryAfter
	// ExitCode is set to the code a command fails with, or -1 if a signal ended it.
	ExitCode int
}

// PermanentError is a failed delivery that no later attempt can make good.
type PermanentError struct {
	Err error
	// Unwatch is set when the recipient is gone, so that later wakes for it would
	// fail as well.
	Unwatch bool
}

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

type hopKey struct{}

// WithHop returns a context whose delivery sends on, and reports to, h.
func WithHop(ctx context.Context, h *Hop) context.Context {
	return context.WithValue(ctx, hopKey{}, h)
}

func hopOf(ctx context.Context) *Hop {
	if h, ok := ctx.Value(hopKey{}).(*Hop); ok {
		return h
	}
	return &Hop{}
}

type Earlier struct {
	EventID int64           `json:"event_id"`
	Kind    transition.Kind `json:"kind"`
	Changed []string        `json:"changed,omitempty"`
	Summary string          `json:"summary"`
	At      time.Time       `json:"at"`
}

type Target struct {
	Name     string
	Coalesce bool
	Delivery
	argv    []*template.Template
	webhook *webhookTargetState
	deliver func(ctx context.Context, payload []byte, env Envelope) error
}

// IsWebhook reports whether this target is a webhook target.
func (t *Target) IsWebhook() bool { return t.webhook != nil }

// HasURLPrefix reports whether this webhook target is scoped by url_prefix
// rather than a single fixed url.
func (t *Target) HasURLPrefix() bool {
	return t.webhook != nil && t.webhook.urlPrefix != ""
}

func New(name string, cfg Config) (*Target, error) {
	delivery, err := NewDelivery(cfg.DeliveryConfig)
	if err != nil {
		return nil, err
	}
	t := &Target{Name: name, Coalesce: cfg.Coalesce, Delivery: delivery}
	if cfg.Type != "exec" && len(cfg.PermanentExitCodes)+len(cfg.UnwatchExitCodes) > 0 {
		return nil, errors.New("permanent_exit_codes and unwatch_exit_codes need type exec")
	}
	for _, code := range slices.Concat(cfg.PermanentExitCodes, cfg.UnwatchExitCodes) {
		if code < 1 || code > 255 {
			return nil, fmt.Errorf("permanent_exit_codes and unwatch_exit_codes: want codes from 1 to 255, got %d", code)
		}
	}
	switch cfg.Type {
	case "exec":
		t.deliver, t.argv, err = execTarget(name, cfg)
	case "webhook":
		t.webhook, t.deliver, err = webhookTarget(cfg)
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
	ctx, cancel := t.WithTimeout(ctx)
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
	// render builds the arguments, with the summary cut to fit in room bytes.
	render := func(env Envelope, room int) ([]string, error) {
		lenientState := env.Kind == transition.Error || env.Kind == transition.Expired
		if lenientState {
			if err := validateArgs(name, argv, env.Args); err != nil {
				return nil, err
			}
		}
		renderArg := func(i int, env Envelope) (string, error) {
			var b strings.Builder
			var err error
			if lenientState {
				err = errorArgv[i].Execute(&b, errorRenderEnvelope(env, argv[i].Tree.Root))
			} else {
				err = argv[i].Execute(&b, env)
			}
			if err != nil {
				return "", fmt.Errorf("command[%d]: %w", i, err)
			}
			return noNUL(b.String()), nil
		}
		args := make([]string, len(argv))
		limit := maxArgString()
		for i := range argv {
			at := func(room int) (string, error) {
				short := env
				short.Summary = diagnostic.TruncateTo(env.Summary, room)
				return renderArg(i, short)
			}
			arg, err := at(room)
			if err != nil {
				return nil, err
			}
			if len(arg) > limit {
				// A template can repeat or escape the summary, so only rendering it
				// tells how much of it fits. If none of it does, the OS says so.
				room := sort.Search(min(room, limit), func(n int) bool {
					arg, renderErr := at(n + 1)
					err = cmp.Or(err, renderErr)
					return len(arg) > limit
				})
				if err != nil {
					return nil, err
				}
				if arg, err = at(room); err != nil {
					return nil, err
				}
			}
			args[i] = arg
		}
		return args, nil
	}
	run := func(ctx context.Context, payload []byte, env Envelope, room int, out *tailWriter) error {
		args, err := render(env, room)
		if err != nil {
			return &PermanentError{Err: err} // The same wake renders the same way each time.
		}
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		// A tracestate rouse inherited belongs to another trace.
		cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "TRACESTATE=") })
		env.Summary = diagnostic.TruncateTo(env.Summary, room)
		cmd.Env = append(cmd.Env, envVars(env)...)
		if tp := hopOf(ctx).Trace.Traceparent(); tp != "" {
			cmd.Env = append(cmd.Env, "TRACEPARENT="+tp)
		}
		// One line per wake, so a command that appends stdin to a file writes JSONL.
		return runCommand(cmd, append(payload[:len(payload):len(payload)], '\n'), out)
	}
	deliver := func(ctx context.Context, payload []byte, env Envelope) error {
		var out tailWriter
		// The OS refuses a command over one argument that is too long, or over all of
		// them and the environment together. The summary is text for people, and
		// whole on stdin, so it gives way until the command starts. How much that
		// takes depends on the OS and its settings, so ask it.
		room := len(env.Summary)
		err := run(ctx, payload, env, room, &out)
		for room = min(room, maxArgString()); errors.Is(err, syscall.E2BIG) && room > 0; {
			room /= 2
			err = run(ctx, payload, env, room, &out)
		}
		if err == nil {
			return nil
		}
		if _, ok := errors.AsType[*PermanentError](err); ok {
			return err
		}
		program := cfg.Command[0]
		left := diagnostic.Max - len(program) - len(err.Error()) - len(": : ")
		failed := fmt.Errorf("%s: %w: %s", program, err, out.tail(left))
		if errors.Is(err, syscall.E2BIG) {
			return &PermanentError{Err: failed} // So are its arguments.
		}
		exit, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			return failed
		}
		code := exit.ExitCode()
		hopOf(ctx).ExitCode = code
		unwatch := slices.Contains(cfg.UnwatchExitCodes, code)
		if unwatch || slices.Contains(cfg.PermanentExitCodes, code) {
			return &PermanentError{Err: failed, Unwatch: unwatch}
		}
		return failed
	}
	return deliver, argv, nil
}

// envVars are the ROUSE_ variables of a command. A value too long for the OS is
// cut here only, since the command also gets the whole envelope on stdin.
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
	limit := maxArgString()
	fit := vars[:0]
	for _, kv := range vars {
		if kv, ok := fitEnv(noNUL(kv), limit); ok {
			fit = append(fit, kv)
		}
	}
	return fit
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

// errBadSecretRef does not quote the ref, which may be a raw secret, and neither
// do the other errors for a ref that does not parse.
var errBadSecretRef = errors.New("invalid secret ref: want env:VAR or file:/abs/path")

// parseSecretRef parses a secret reference of the form "env:VAR_NAME" or
// "file:/abs/path".
func parseSecretRef(ref string) (kind, loc string, err error) {
	kind, loc, found := strings.Cut(ref, ":")
	if !found {
		return "", "", errBadSecretRef
	}
	switch kind {
	case "env":
		if !isValidEnvName(loc) {
			return "", "", errors.New("invalid env secret ref: want env:VAR with a valid environment variable name")
		}
		return kind, loc, nil
	case "file":
		if loc == "" || strings.ContainsRune(loc, '\x00') || !filepath.IsAbs(loc) {
			return "", "", errors.New("invalid file secret ref: want file: and an absolute path")
		}
		return kind, loc, nil
	default:
		return "", "", errBadSecretRef
	}
}

// resolveSecretRef resolves an "env:VAR_NAME" or "file:/abs/path" secret
// reference from the process environment or filesystem. For file refs, it
// opens the path once (following symlinks to regular files, such as secret
// mounts) and validates regular-file mode on the opened descriptor to avoid
// stat/open TOCTOU races.
func resolveSecretRef(ref string) (string, error) {
	kind, loc, err := parseSecretRef(ref)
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
		f, err := os.Open(loc)
		if err != nil {
			return "", fmt.Errorf("secret ref %q: %w", ref, err)
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return "", fmt.Errorf("secret ref %q: %w", ref, err)
		}
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("secret ref %q: not a regular file", ref)
		}
		data, err := io.ReadAll(f)
		if err != nil {
			return "", fmt.Errorf("secret ref %q: %w", ref, err)
		}
		val := strings.TrimRight(string(data), "\r\n")
		if val == "" {
			return "", fmt.Errorf("secret ref %q: file is empty", ref)
		}
		return val, nil
	default:
		return "", errBadSecretRef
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

// foldHeader is the key a watch's header is compared by. CGI and WSGI backends
// read "_" and "-" in a header name alike, so X_Tenant would pass for X-Tenant.
func foldHeader(name string) string {
	return http.CanonicalHeaderKey(strings.ReplaceAll(name, "_", "-"))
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

var reservedSignatureHeaders = map[string]bool{
	"Idempotency-Key":     true,
	"X-Rouse-Event":       true,
	"X-Rouse-Kind":        true,
	"X-Rouse-Watch-Id":    true,
	"X-Rouse-Ref":         true,
	"Content-Type":        true,
	"User-Agent":          true,
	"Authorization":       true,
	"Proxy-Authorization": true,
	"Cookie":              true,
	trace.Header:          true,
}

// asciiLower lowercases only A-Z. Unicode folds letters such as U+0130 onto
// ASCII ones, but IDNA, which picks the host that is dialed, does not.
func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if 'A' <= r && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, s)
}

func normalizeAuthority(u *url.URL) (string, error) {
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("scheme must be http or https")
	}
	host := asciiLower(u.Hostname())
	if host == "" {
		return "", errors.New("host is required")
	}
	port := u.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	if port != "" {
		return scheme + "://" + net.JoinHostPort(host, port), nil
	}
	if strings.Contains(host, ":") {
		return scheme + "://[" + host + "]", nil
	}
	return scheme + "://" + host, nil
}

var hexEscape = regexp.MustCompile(`%[0-9A-Fa-f]{2}`)

// unescapeLenient decodes every valid percent-escape in s and keeps any other
// "%" as it is, where url.PathUnescape decodes nothing at all.
func unescapeLenient(s string) string {
	return hexEscape.ReplaceAllStringFunc(s, func(esc string) string {
		b, _ := hex.DecodeString(esc[1:])
		return string(b)
	})
}

// validateCleanURLPath rejects raw or percent-encoded traversal segments,
// encoded slashes, backslashes, double slashes, and control characters so URL
// prefix checks cannot be bypassed by path normalization differences. A backend
// may drop a ";" path parameter or decode a second time, so neither may hide a
// dot segment.
func validateCleanURLPath(u *url.URL) (string, error) {
	rawPath := u.EscapedPath()
	lower := strings.ToLower(rawPath)
	for _, bad := range []string{"%2f", "%5c", "%00", `\`, "//"} {
		if strings.Contains(lower, bad) {
			return "", fmt.Errorf("path contains forbidden sequence %q", bad)
		}
	}
	for _, seg := range strings.Split(rawPath, "/") {
		unesc, err := url.PathUnescape(seg)
		if err != nil {
			return "", fmt.Errorf("invalid percent-encoding in path: %w", err)
		}
		if strings.ContainsFunc(unesc, unicode.IsControl) {
			return "", errors.New("path contains control characters")
		}
		if strings.ContainsAny(unesc, `/\`) {
			return "", errors.New("path contains encoded separator")
		}
		twice := unescapeLenient(unesc)
		if strings.ContainsFunc(twice, unicode.IsControl) {
			return "", errors.New("path contains double-encoded control characters")
		}
		for _, part := range strings.FieldsFunc(twice, func(r rune) bool { return r == '/' || r == '\\' }) {
			if name, _, _ := strings.Cut(part, ";"); name == "." || name == ".." {
				return "", errors.New("path contains dot segment")
			}
		}
	}
	p := u.Path
	if p == "" {
		p = "/"
	}
	if !strings.HasPrefix(p, "/") {
		return "", errors.New("path must be absolute")
	}
	trimmed := strings.TrimSuffix(p, "/")
	if trimmed == "" {
		trimmed = "/"
	}
	if path.Clean(trimmed) != trimmed {
		return "", errors.New("path is not canonical")
	}
	return p, nil
}

// ValidateURLPrefix validates and normalizes an operator-configured webhook
// URL prefix (http/https, no userinfo/query/fragment, clean path).
func ValidateURLPrefix(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" {
		return "", fmt.Errorf("url_prefix must be a valid http(s) URL, got %q", redact.URL(raw))
	}
	if u.User != nil {
		return "", errors.New("url_prefix must not contain userinfo")
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", errors.New("url_prefix must not contain a query string")
	}
	if u.Fragment != "" || u.RawFragment != "" {
		return "", errors.New("url_prefix must not contain a fragment")
	}
	auth, err := normalizeAuthority(u)
	if err != nil {
		return "", fmt.Errorf("url_prefix: %w", err)
	}
	cleanPath, err := validateCleanURLPath(u)
	if err != nil {
		return "", fmt.Errorf("url_prefix: %w", err)
	}
	return auth + (&url.URL{Path: cleanPath}).EscapedPath(), nil
}

// MatchURLPrefix verifies rawURL strictly matches rawPrefix under exact
// normalized scheme/host:port, no userinfo/fragment, traversal-free path, and
// strict path-segment boundaries.
func MatchURLPrefix(rawURL, rawPrefix string) error {
	normPrefix, err := ValidateURLPrefix(rawPrefix)
	if err != nil {
		return err
	}
	pu, err := url.Parse(normPrefix)
	if err != nil {
		return err
	}
	pAuth, err := normalizeAuthority(pu)
	if err != nil {
		return err
	}
	pPath := pu.Path
	if pPath == "" {
		pPath = "/"
	}

	u, err := url.Parse(rawURL)
	if err != nil || u.Opaque != "" {
		return fmt.Errorf("webhook url must be a valid http(s) URL, got %q", redact.URL(rawURL))
	}
	if u.User != nil {
		return errors.New("webhook url must not contain embedded credentials")
	}
	if u.Fragment != "" || u.RawFragment != "" {
		return errors.New("webhook url must not contain a fragment")
	}
	auth, err := normalizeAuthority(u)
	if err != nil {
		return fmt.Errorf("webhook url: %w", err)
	}
	if auth != pAuth {
		return fmt.Errorf("webhook url %q does not match allowed prefix %q", redact.URL(rawURL), normPrefix)
	}
	uPath, err := validateCleanURLPath(u)
	if err != nil {
		return fmt.Errorf("webhook url: %w", err)
	}
	var matched bool
	switch {
	case pPath == "/":
		matched = strings.HasPrefix(uPath, "/")
	case strings.HasSuffix(pPath, "/"):
		matched = strings.HasPrefix(uPath, pPath)
	default:
		matched = uPath == pPath || strings.HasPrefix(uPath, pPath+"/")
	}
	if !matched {
		return fmt.Errorf("webhook url %q does not match allowed prefix %q", redact.URL(rawURL), normPrefix)
	}
	return nil
}

func validateWebhookMethod(raw string) (string, error) {
	method := strings.ToUpper(strings.TrimSpace(raw))
	if method == "" {
		return http.MethodPost, nil
	}
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
		return method, nil
	default:
		return "", fmt.Errorf("webhook method must be POST, PUT, or PATCH, got %q", raw)
	}
}

func validateSignatureHeader(name string) error {
	if name == "" {
		return nil
	}
	if !isValidHeaderName(name) {
		return fmt.Errorf("signature_header: invalid name %q", name)
	}
	if reservedSignatureHeaders[http.CanonicalHeaderKey(name)] {
		return fmt.Errorf("signature_header %s is reserved", name)
	}
	return nil
}

// NormalizeAndValidateWebhookSpec validates and normalizes a standalone inline
// webhook spec (not bound to a named webhook target). When resolveSecrets is
// true, it also checks that every referenced env var or secret file currently
// resolves to a non-empty value without storing the resolved values in spec.
func NormalizeAndValidateWebhookSpec(spec *WebhookSpec, resolveSecrets bool) error {
	u, err := url.Parse(spec.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Opaque != "" {
		return fmt.Errorf("webhook url must be an http(s) URL, got %q", redact.URL(spec.URL))
	}
	if u.User != nil {
		return errors.New("webhook url must not contain embedded credentials; use bearer or secret_headers")
	}
	if u.Fragment != "" || u.RawFragment != "" {
		return errors.New("webhook url must not contain a fragment")
	}
	if _, err := validateCleanURLPath(u); err != nil {
		return fmt.Errorf("webhook url: %w", err)
	}
	method, err := validateWebhookMethod(spec.Method)
	if err != nil {
		return err
	}
	spec.Method = method

	seenHeaders := map[string]bool{}
	for name, val := range spec.Headers {
		if !isValidHeaderName(name) {
			return fmt.Errorf("webhook header: invalid name %q", name)
		}
		if hasHeaderControlChar(val) {
			return fmt.Errorf("webhook header %s: value contains control characters", name)
		}
		canon := foldHeader(name)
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
		if _, _, err := parseSecretRef(spec.Bearer); err != nil {
			return fmt.Errorf("webhook bearer: %w", err)
		}
		if resolveSecrets {
			val, err := resolveSecretRef(spec.Bearer)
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
		canon := foldHeader(name)
		if reservedRouseWebhookHeaders[canon] {
			return fmt.Errorf("webhook secret_header %s is reserved by rouse", name)
		}
		if seenHeaders[canon] {
			return fmt.Errorf("webhook secret_header %s conflicts with another header", name)
		}
		if _, _, err := parseSecretRef(ref); err != nil {
			return fmt.Errorf("webhook secret_header %s: %w", name, err)
		}
		if resolveSecrets {
			val, err := resolveSecretRef(ref)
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
		if err := validateSignatureHeader(spec.SignatureHeader); err != nil {
			return fmt.Errorf("webhook %w", err)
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
		if seenHeaders[foldHeader(sigHeader)] {
			return fmt.Errorf("webhook header %s conflicts with signature header", sigHeader)
		}
		if _, _, err := parseSecretRef(spec.Secret); err != nil {
			return fmt.Errorf("webhook secret: %w", err)
		}
		if resolveSecrets {
			if _, err := resolveSecretRef(spec.Secret); err != nil {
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

// ValidateWatchWebhook validates a watch-level WebhookSpec bound to this
// operator-configured webhook target. Credentials come strictly from the
// target; watch-level URL (matching url_prefix or fixed url), method,
// non-secret non-colliding headers, and JSON bodies may customize the request.
func (t *Target) ValidateWatchWebhook(spec *WebhookSpec) error {
	if !t.IsWebhook() {
		return fmt.Errorf("target %q is not a webhook target", t.Name)
	}
	if spec.Bearer != "" || spec.Secret != "" || len(spec.SecretHeaders) > 0 || spec.SignatureHeader != "" {
		return fmt.Errorf("webhook credentials and signature_header are controlled by target %q and cannot be set on the watch", t.Name)
	}
	w := t.webhook
	if w.urlPrefix != "" {
		if spec.URL == "" {
			return fmt.Errorf("webhook target %q uses url_prefix and requires webhook.url", t.Name)
		}
		if err := MatchURLPrefix(spec.URL, w.urlPrefix); err != nil {
			return fmt.Errorf("webhook target %q: %w", t.Name, err)
		}
	} else if spec.URL != "" {
		if !sameNormalizedURL(spec.URL, w.fixedURL) {
			return fmt.Errorf("webhook target %q has fixed url %q; webhook.url must match or be omitted", t.Name, redact.URL(w.fixedURL))
		}
	}
	if spec.Method != "" {
		method, err := validateWebhookMethod(spec.Method)
		if err != nil {
			return err
		}
		spec.Method = method
	}
	seenHeaders := map[string]bool{}
	for name, val := range spec.Headers {
		if !isValidHeaderName(name) {
			return fmt.Errorf("webhook header: invalid name %q", name)
		}
		if hasHeaderControlChar(val) {
			return fmt.Errorf("webhook header %s: value contains control characters", name)
		}
		canon := foldHeader(name)
		if forbiddenStaticWebhookHeaders[canon] {
			return fmt.Errorf("webhook header %s cannot be set on a watch; configure credentials on target %q", name, t.Name)
		}
		if reservedRouseWebhookHeaders[canon] {
			return fmt.Errorf("webhook header %s is reserved by rouse", name)
		}
		if canon == "Connection" {
			return errors.New("webhook header Connection cannot be set on a watch: it makes a proxy drop the headers it names")
		}
		if w.reservedHeaderKeys[canon] {
			return fmt.Errorf("webhook header %s cannot override a header configured on target %q", name, t.Name)
		}
		if seenHeaders[canon] {
			return fmt.Errorf("webhook header %s is duplicated", name)
		}
		seenHeaders[canon] = true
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

func sameNormalizedURL(a, b string) bool {
	ua, errA := url.Parse(a)
	ub, errB := url.Parse(b)
	if errA != nil || errB != nil || ua.Opaque != "" || ub.Opaque != "" {
		return false
	}
	if ua.User != nil || ub.User != nil {
		return a == b
	}
	authA, errA := normalizeAuthority(ua)
	authB, errB := normalizeAuthority(ub)
	if errA != nil || errB != nil || authA != authB {
		return false
	}
	pa, pb := ua.Path, ub.Path
	if pa == "" {
		pa = "/"
	}
	if pb == "" {
		pb = "/"
	}
	return pa == pb && ua.RawQuery == ub.RawQuery && ua.Fragment == ub.Fragment
}

func validateWebhookJSONBody(label string, raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, trimmed); err != nil {
		return nil, fmt.Errorf("%s must be valid JSON", label)
	}
	return json.RawMessage(compacted.Bytes()), nil
}

// renderWebhookBody returns the JSON bytes for a custom webhook body template,
// safely interpolating standard rouse delivery metadata placeholders inside
// JSON string leaf values (including Unicode-escaped placeholders) while
// preserving JSON validity and number precision.
func renderWebhookBody(raw json.RawMessage, env Envelope, deliveryID string) ([]byte, error) {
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
	var doc any
	if err := transition.Decode(raw, &doc); err != nil {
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
	rendered, err := transition.Canonical(walk(doc))
	if err != nil {
		return nil, fmt.Errorf("webhook body: %w", err)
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

type webhookTargetState struct {
	fixedURL           string
	urlPrefix          string
	method             string
	headers            http.Header
	bearerRef          string
	secretHeaderRefs   map[string]string
	secretRef          string
	secretEnvVal       []byte
	sigHeader          string
	reservedHeaderKeys map[string]bool // by foldHeader
}

func (w *webhookTargetState) resolveDelivery(rawURL, methodOverride string, watchHeaders map[string]string, bodySpec, expireBodySpec json.RawMessage, payload []byte, env Envelope) (webhookRequest, []byte, error) {
	headers := make(http.Header, len(watchHeaders)+len(w.headers)+len(w.secretHeaderRefs)+1)
	for k, v := range watchHeaders {
		headers.Set(k, v)
	}
	for k, vs := range w.headers {
		headers[k] = slices.Clone(vs)
	}
	var secrets []string
	if w.bearerRef != "" {
		tok, err := resolveSecretRef(w.bearerRef)
		if err != nil {
			return webhookRequest{}, nil, fmt.Errorf("webhook bearer: %w", err)
		}
		if hasHeaderControlChar(tok) {
			return webhookRequest{}, nil, errors.New("webhook bearer: resolved secret contains control characters")
		}
		headers.Set("Authorization", "Bearer "+tok)
		secrets = append(secrets, tok)
	}
	for k, ref := range w.secretHeaderRefs {
		val, err := resolveSecretRef(ref)
		if err != nil {
			return webhookRequest{}, nil, fmt.Errorf("webhook secret_header %s: %w", k, err)
		}
		if hasHeaderControlChar(val) {
			return webhookRequest{}, nil, fmt.Errorf("webhook secret_header %s: resolved secret contains control characters", k)
		}
		headers.Set(k, val)
		secrets = append(secrets, val)
	}
	secret := w.secretEnvVal
	if w.secretRef != "" {
		val, err := resolveSecretRef(w.secretRef)
		if err != nil {
			return webhookRequest{}, nil, fmt.Errorf("webhook secret: %w", err)
		}
		secret = []byte(val)
		secrets = append(secrets, val)
	} else if len(secret) > 0 {
		secrets = append(secrets, string(secret))
	}
	secrets = append(secrets, redact.URLSecrets(rawURL)...)
	secrets = append(secrets, redact.HeaderSecrets(headers)...)

	method := w.method
	if methodOverride != "" {
		method = methodOverride
	}

	var customBody []byte
	selectedBody := bodySpec
	if env.Kind == transition.Expired && len(expireBodySpec) > 0 {
		selectedBody = expireBodySpec
	}
	if len(selectedBody) > 0 {
		var err error
		customBody, err = renderWebhookBody(selectedBody, env, idempotencyKey(env))
		if err != nil {
			return webhookRequest{}, nil, err
		}
	} else if len(payload) == 0 {
		var err error
		payload, err = transition.Canonical(env)
		if err != nil {
			return webhookRequest{}, nil, err
		}
	}

	return webhookRequest{
		rawURL:     rawURL,
		method:     method,
		headers:    headers,
		secret:     secret,
		sigHeader:  w.sigHeader,
		customBody: customBody,
		secrets:    secrets,
	}, payload, nil
}

// DeliverWithSpec delivers env through this operator-configured webhook target
// using per-watch URL/method/non-secret headers/custom JSON body overrides
// while keeping credentials strictly bound to the target.
func (t *Target) DeliverWithSpec(ctx context.Context, spec WebhookSpec, env Envelope) error {
	if err := t.ValidateWatchWebhook(&spec); err != nil {
		return err
	}
	rawURL := t.webhook.fixedURL
	if rawURL == "" {
		rawURL = spec.URL
	}
	req, payload, err := t.webhook.resolveDelivery(rawURL, spec.Method, spec.Headers, spec.Body, spec.ExpireBody, nil, env)
	if err != nil {
		return err
	}
	ctx, cancel := t.WithTimeout(ctx)
	defer cancel()
	return sendWebhook(ctx, req, payload, env)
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
	body := payload
	if len(cfg.customBody) > 0 {
		body = cfg.customBody
	}
	shown := redact.URL(cfg.rawURL)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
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
	// Set last, so a configured traceparent cannot break the chain. Refusing one
	// instead would kill the queued wakes of watches that already set it.
	hop := hopOf(ctx)
	if tp := hop.Trace.Traceparent(); tp != "" {
		req.Header.Set(trace.Header, tp)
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
	hop.HTTPStatus = resp.StatusCode
	if resp.StatusCode == http.StatusSwitchingProtocols {
		// The body is now the bare connection. Reads of it outlast ctx, and it may
		// never end, so only close it.
		return errors.New(diagnostic.Truncate(fmt.Sprintf("%s %s: %s", method, shown, redact.Secrets(resp.Status, cfg.secrets...))))
	}
	defer drain(resp.Body, cancel)
	if resp.StatusCode/100 == 2 {
		return nil
	}
	if after, ok := parseRetryAfter(resp.Header.Get("Retry-After")); ok {
		hop.RetryAfter = &after
	}
	err = errors.New(diagnostic.Truncate(fmt.Sprintf("%s %s: %s: %s", method, shown, redact.Secrets(resp.Status, cfg.secrets...), readErrorBody(resp.Body, cfg.secrets))))
	if permanentStatus(resp.StatusCode, hop.RetryAfter != nil) {
		return &PermanentError{Err: err}
	}
	return err
}

const (
	drainBytes = 256 << 10
	drainTime  = 50 * time.Millisecond
)

// drain reads the rest of an answer, since only a body read to its end leaves
// the connection to the next delivery. The answer is in by then, so a receiver
// that sends too much or stalls must not hold that delivery up: past the limits,
// which are those net/http has for a closed body since Go 1.27, a new connection
// is cheaper. cancel ends the request of body.
func drain(body io.Reader, cancel context.CancelFunc) {
	defer time.AfterFunc(drainTime, cancel).Stop()
	io.CopyN(io.Discard, body, drainBytes+1)
}

// permanentStatus reports whether a webhook's answer rules out every later
// attempt: it blames the request itself, or says that the resource is gone for
// good. Any other status can pass. A token being rotated answers 401 or 403, and
// a proxy whose backend restarts answers 404. A 413 with a Retry-After is
// temporary (RFC 9110, section 15.5.14).
func permanentStatus(code int, retryAfter bool) bool {
	switch code {
	case http.StatusRequestEntityTooLarge:
		return !retryAfter
	case http.StatusBadRequest, http.StatusGone, http.StatusRequestURITooLong, http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// DeliverWebhook resolves secret references from a standalone inline
// WebhookSpec at delivery time and sends the HTTP callback using rouse's
// standard webhook transport, HMAC-SHA256 signing, deterministic
// Idempotency-Key, and error redaction. Only ctx bounds how long it takes.
func DeliverWebhook(ctx context.Context, spec WebhookSpec, env Envelope) error {
	if err := NormalizeAndValidateWebhookSpec(&spec, false); err != nil {
		return err
	}
	st := &webhookTargetState{
		method:           spec.Method,
		bearerRef:        spec.Bearer,
		secretHeaderRefs: spec.SecretHeaders,
		secretRef:        spec.Secret,
		sigHeader:        spec.SignatureHeader,
	}
	req, payload, err := st.resolveDelivery(spec.URL, spec.Method, spec.Headers, spec.Body, spec.ExpireBody, nil, env)
	if err != nil {
		return err
	}
	return sendWebhook(ctx, req, payload, env)
}

func webhookTarget(cfg Config) (*webhookTargetState, func(context.Context, []byte, Envelope) error, error) {
	if cfg.URL != "" && cfg.URLPrefix != "" {
		return nil, nil, errors.New("webhook target cannot set both url and url_prefix")
	}
	if cfg.URL == "" && cfg.URLPrefix == "" {
		return nil, nil, errors.New("webhook target requires url or url_prefix")
	}
	var fixedURL, urlPrefix string
	if cfg.URL != "" {
		rawURL, err := ExpandEnv(cfg.URL)
		if err != nil {
			return nil, nil, fmt.Errorf("url: %w", err)
		}
		if !strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://") {
			return nil, nil, fmt.Errorf("webhook needs an http(s) url, got %q", redact.URL(rawURL))
		}
		fixedURL = rawURL
	}
	if cfg.URLPrefix != "" {
		rawPrefix, err := ExpandEnv(cfg.URLPrefix)
		if err != nil {
			return nil, nil, fmt.Errorf("url_prefix: %w", err)
		}
		norm, err := ValidateURLPrefix(rawPrefix)
		if err != nil {
			return nil, nil, err
		}
		urlPrefix = norm
	}
	method, err := validateWebhookMethod(cfg.Method)
	if err != nil {
		return nil, nil, err
	}
	headers := make(http.Header, len(cfg.Headers))
	reserved := map[string]bool{}
	for k, v := range cfg.Headers {
		if !isValidHeaderName(k) {
			return nil, nil, fmt.Errorf("header: invalid name %q", k)
		}
		val, err := ExpandEnv(v)
		if err != nil {
			return nil, nil, fmt.Errorf("header %s: %w", k, err)
		}
		if hasHeaderControlChar(val) {
			return nil, nil, fmt.Errorf("header %s: value contains control characters", k)
		}
		canon := http.CanonicalHeaderKey(k)
		if reservedRouseWebhookHeaders[canon] {
			return nil, nil, fmt.Errorf("header %s is reserved by rouse", k)
		}
		if reserved[canon] {
			return nil, nil, fmt.Errorf("header %s is duplicated", k)
		}
		headers.Set(k, val)
		reserved[canon] = true
	}
	if cfg.Bearer != "" {
		if reserved["Authorization"] {
			return nil, nil, errors.New("bearer conflicts with Authorization header")
		}
		val, err := resolveSecretRef(cfg.Bearer)
		if err != nil {
			return nil, nil, fmt.Errorf("bearer: %w", err)
		}
		if hasHeaderControlChar(val) {
			return nil, nil, errors.New("bearer: resolved secret contains control characters")
		}
		reserved["Authorization"] = true
	}
	for k, ref := range cfg.SecretHeaders {
		if !isValidHeaderName(k) {
			return nil, nil, fmt.Errorf("secret_header: invalid name %q", k)
		}
		canon := http.CanonicalHeaderKey(k)
		if reservedRouseWebhookHeaders[canon] {
			return nil, nil, fmt.Errorf("secret_header %s is reserved by rouse", k)
		}
		if reserved[canon] {
			return nil, nil, fmt.Errorf("secret_header %s conflicts with another header", k)
		}
		val, err := resolveSecretRef(ref)
		if err != nil {
			return nil, nil, fmt.Errorf("secret_header %s: %w", k, err)
		}
		if hasHeaderControlChar(val) {
			return nil, nil, fmt.Errorf("secret_header %s: resolved secret contains control characters", k)
		}
		reserved[canon] = true
	}
	if cfg.Secret != "" && cfg.SecretEnv != "" {
		return nil, nil, errors.New("set secret or secret_env, not both")
	}
	var secretEnvVal []byte
	if cfg.SecretEnv != "" {
		if secretEnvVal = []byte(os.Getenv(cfg.SecretEnv)); len(secretEnvVal) == 0 {
			return nil, nil, fmt.Errorf("secret: $%s is empty", cfg.SecretEnv)
		}
	}
	if cfg.Secret != "" {
		if _, err := resolveSecretRef(cfg.Secret); err != nil {
			return nil, nil, fmt.Errorf("secret: %w", err)
		}
	}
	if cfg.SignatureHeader != "" {
		if err := validateSignatureHeader(cfg.SignatureHeader); err != nil {
			return nil, nil, err
		}
	}
	sigHeader := cfg.SignatureHeader
	if sigHeader == "" {
		sigHeader = "X-Rouse-Signature"
	}
	if cfg.Secret != "" || cfg.SecretEnv != "" {
		canonSig := http.CanonicalHeaderKey(sigHeader)
		if reserved[canonSig] {
			return nil, nil, fmt.Errorf("header %s conflicts with signature header", sigHeader)
		}
		reserved[canonSig] = true
	}

	folded := make(map[string]bool, len(reserved))
	for name := range reserved {
		folded[foldHeader(name)] = true
	}
	st := &webhookTargetState{
		fixedURL:           fixedURL,
		urlPrefix:          urlPrefix,
		method:             method,
		headers:            headers,
		bearerRef:          cfg.Bearer,
		secretHeaderRefs:   maps.Clone(cfg.SecretHeaders),
		secretRef:          cfg.Secret,
		secretEnvVal:       secretEnvVal,
		sigHeader:          sigHeader,
		reservedHeaderKeys: folded,
	}
	deliver := func(ctx context.Context, payload []byte, env Envelope) error {
		if st.fixedURL == "" {
			return errors.New("webhook target uses url_prefix and requires a per-watch webhook.url")
		}
		req, outPayload, err := st.resolveDelivery(st.fixedURL, "", nil, nil, nil, payload, env)
		if err != nil {
			return err
		}
		return sendWebhook(ctx, req, outPayload, env)
	}
	return st, deliver, nil
}
