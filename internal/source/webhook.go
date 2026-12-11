package source

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"text/template"

	"github.com/chhoumann/rouse/internal/transition"
)

// MaxWebhookBody is GitHub's documented webhook payload cap (25 MiB); no
// sender we route sends more.
const MaxWebhookBody = 25 << 20

// RouteSpec declares how a webhook payload becomes observations.
type RouteSpec struct {
	Auth Auth `json:"auth"`
	// DeliveryHeader names a header with a unique delivery ID (such as
	// X-GitHub-Delivery). Without it, deliveries dedupe by payload SHA-256.
	DeliveryHeader string `json:"delivery_header"`
	// Items is a dot path to an array whose elements are each one observation
	// (Alertmanager's "alerts"). Empty means the payload is one observation.
	Items string `json:"items"`
	// Match drops items it does not hold for.
	Match transition.Match `json:"match"`
	// Subject is a text/template over the item, such as "{{.rule}}:{{.subject}}".
	Subject string `json:"subject"`
	// Fields maps observation field names to dot paths in the item.
	Fields map[string]string `json:"fields"`
}

// Auth verifies a delivery.
//
//	hmac-sha256  Header holds hex HMAC-SHA256 of the body, after Prefix (such as "sha256=")
//	bearer       Authorization: Bearer <secret>
//	header       Header holds the secret itself
//	none         no check; only for loopback listeners
type Auth struct {
	Type      string `json:"type"`
	Header    string `json:"header"`
	Prefix    string `json:"prefix"`
	SecretEnv string `json:"secret_env"`
}

// Route is a compiled RouteSpec.
type Route struct {
	spec    RouteSpec
	secret  []byte
	subject *template.Template
}

// Item is one observation from a delivery.
type Item struct {
	Subject     string
	Observation transition.Observation
}

// ErrUnauthorized reports a delivery that failed authentication.
var ErrUnauthorized = errors.New("unauthorized")

// NewRoute validates spec and reads its secret from the environment.
func NewRoute(spec RouteSpec) (*Route, error) {
	r := &Route{spec: spec}
	switch spec.Auth.Type {
	case "none":
	case "hmac-sha256", "header":
		if spec.Auth.Header == "" {
			return nil, fmt.Errorf("auth %s needs header", spec.Auth.Type)
		}
		fallthrough
	case "bearer":
		if spec.Auth.SecretEnv == "" {
			return nil, fmt.Errorf("auth %s needs secret_env", spec.Auth.Type)
		}
		r.secret = []byte(os.Getenv(spec.Auth.SecretEnv))
		if len(r.secret) == 0 {
			return nil, fmt.Errorf("auth secret: $%s is empty", spec.Auth.SecretEnv)
		}
	default:
		return nil, fmt.Errorf("auth type must be hmac-sha256, bearer, header or none, got %q", spec.Auth.Type)
	}
	if spec.Subject == "" {
		return nil, errors.New("subject is required")
	}
	if len(spec.Fields) == 0 {
		return nil, errors.New("fields are required")
	}
	if err := spec.Match.Validate(); err != nil {
		return nil, fmt.Errorf("match: %w", err)
	}
	tmpl, err := template.New("subject").Option("missingkey=error").Parse(spec.Subject)
	if err != nil {
		return nil, fmt.Errorf("subject: %w", err)
	}
	r.subject = tmpl
	return r, nil
}

// Verify authenticates a delivery in constant time.
func (r *Route) Verify(h http.Header, body []byte) error {
	var ok bool
	switch r.spec.Auth.Type {
	case "none":
		ok = true
	case "bearer":
		got, found := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
		ok = found && subtle.ConstantTimeCompare([]byte(got), r.secret) == 1
	case "header":
		ok = subtle.ConstantTimeCompare([]byte(h.Get(r.spec.Auth.Header)), r.secret) == 1
	case "hmac-sha256":
		got, found := strings.CutPrefix(h.Get(r.spec.Auth.Header), r.spec.Auth.Prefix)
		sig, err := hex.DecodeString(got)
		mac := hmac.New(sha256.New, r.secret)
		mac.Write(body)
		ok = found && err == nil && hmac.Equal(sig, mac.Sum(nil))
	}
	if !ok {
		return ErrUnauthorized
	}
	return nil
}

// DeliveryID identifies a delivery for dedupe.
func (r *Route) DeliveryID(h http.Header, body []byte) string {
	if r.spec.DeliveryHeader != "" {
		if id := h.Get(r.spec.DeliveryHeader); id != "" {
			return "header:" + id
		}
	}
	sum := sha256.Sum256(body)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// Items turns a decoded payload into observations, one per matching item.
func (r *Route) Items(doc any) ([]Item, error) {
	items := []any{doc}
	if r.spec.Items != "" {
		v, _ := transition.Lookup(doc, r.spec.Items)
		list, ok := v.([]any)
		if !ok {
			return nil, fmt.Errorf("items: %q is not an array", r.spec.Items)
		}
		items = list
	}
	var out []Item
	for i, item := range items {
		if len(r.spec.Match) > 0 && !r.spec.Match.Holds(item) {
			continue
		}
		var b strings.Builder
		if err := r.subject.Execute(&b, item); err != nil {
			return nil, fmt.Errorf("item %d: subject: %w", i, err)
		}
		if b.Len() == 0 {
			return nil, fmt.Errorf("item %d: subject is empty", i)
		}
		out = append(out, Item{Subject: b.String(), Observation: Extract(item, r.spec.Fields)})
	}
	return out, nil
}
