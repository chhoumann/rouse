package source

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/template"

	"github.com/chhoumann/rouse/internal/transition"
)

type RouteSpec struct {
	Auth Auth `json:"auth"`
	// DeliveryHeader names a header with a unique delivery ID, such as
	// X-GitHub-Delivery, and DeliveryField a dot path to one in the payload.
	// A delivery whose ID was seen within dedupe_ttl changes nothing. Without
	// an ID a delivery is always evaluated, and one that repeats the stored
	// state wakes no one. An hmac-sha256 signature covers the body, not a
	// header, so prefer DeliveryField when the signed payload carries an ID:
	// a captured delivery replayed under a fresh header ID is evaluated again.
	DeliveryHeader string `json:"delivery_header"`
	DeliveryField  string `json:"delivery_field"`
	// Items is a dot path to an array whose elements are each one observation
	// (Alertmanager's "alerts"). Empty means the payload is one observation.
	Items string `json:"items"`
	// Match drops items it does not hold for.
	Match transition.Match `json:"match"`
	// Subject is a text/template over the item, such as "{{.rule}}:{{.subject}}".
	Subject string `json:"subject"`
	// Fields maps observation field names to dot paths in the item.
	Fields map[string]string `json:"fields"`
	// MaxBodyBytes bounds a delivery's body. Without it a route that GitHub
	// delivers to takes what GitHub sends at most, and any other has no limit.
	MaxBodyBytes *int64 `json:"max_body_bytes"`
}

// gitHubMaxBody is GitHub's documented cap on a webhook payload, 25 MB.
const gitHubMaxBody = 25_000_000

// maxBody is the most bytes to read of a delivery, or 0 for no limit.
func (s RouteSpec) maxBody() int64 {
	switch {
	case s.MaxBodyBytes != nil:
		return *s.MaxBodyBytes
	case strings.EqualFold(s.DeliveryHeader, "X-GitHub-Delivery"):
		return gitHubMaxBody
	}
	return 0
}

// Auth verifies a delivery.
//
//	hmac-sha256  Header holds hex HMAC-SHA256 of the body, after Prefix (such as "sha256=")
//	bearer       Authorization: Bearer <secret>
//	header       Header holds the secret itself
//	none         no credentials; allowed only when the TCP listener is loopback, and refuses browsers
type Auth struct {
	Type      string `json:"type"`
	Header    string `json:"header"`
	Prefix    string `json:"prefix"`
	SecretEnv string `json:"secret_env"`
}

type Route struct {
	spec    RouteSpec
	secret  []byte
	match   transition.Matcher
	subject *template.Template
}

type Item struct {
	Subject     string
	Observation transition.Observation
}

type Delivery struct {
	ID    string
	Items []Item
}

var (
	ErrUnauthorized    = errors.New("unauthorized")
	ErrPayloadTooLarge = errors.New("payload too large")
	ErrBadPayload      = errors.New("bad payload")
	ErrInvalidItems    = errors.New("invalid items")
)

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
	if spec.DeliveryHeader != "" && spec.DeliveryField != "" {
		return nil, errors.New("set delivery_header or delivery_field, not both")
	}
	if spec.MaxBodyBytes != nil && *spec.MaxBodyBytes < 1 {
		return nil, fmt.Errorf("max_body_bytes: want a positive number, got %d", *spec.MaxBodyBytes)
	}
	if spec.Subject == "" {
		return nil, errors.New("subject is required")
	}
	if len(spec.Fields) == 0 {
		return nil, errors.New("fields are required")
	}
	if _, reserved := spec.Fields["prev"]; reserved {
		return nil, errors.New(`field name "prev" is reserved`)
	}
	match, err := spec.Match.Compile()
	if err != nil {
		return nil, fmt.Errorf("match: %w", err)
	}
	r.match = match
	tmpl, err := template.New("subject").Option("missingkey=error").Parse(spec.Subject)
	if err != nil {
		return nil, fmt.Errorf("subject: %w", err)
	}
	r.subject = tmpl
	return r, nil
}

// Open reports whether the route accepts deliveries without credentials.
func (r *Route) Open() bool { return r.spec.Auth.Type == "none" }

// ParseRequest authenticates req, reads and verifies its JSON body, and extracts
// its delivery ID and matched items. What the headers alone can prove wrong is
// refused before the body is read.
func (r *Route) ParseRequest(w http.ResponseWriter, req *http.Request) (Delivery, error) {
	if err := r.authorize(req.Header); err != nil {
		return Delivery{}, err
	}
	reader := req.Body
	if limit := r.spec.maxBody(); limit > 0 {
		reader = http.MaxBytesReader(w, reader, limit)
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return Delivery{}, fmt.Errorf("%w: %w", ErrPayloadTooLarge, err)
		}
		return Delivery{}, fmt.Errorf("%w: %w", ErrBadPayload, err)
	}
	if err := r.verify(req.Header, body); err != nil {
		return Delivery{}, err
	}
	var doc any
	if err := transition.Decode(body, &doc); err != nil {
		return Delivery{}, fmt.Errorf("%w: payload is not JSON: %w", ErrBadPayload, err)
	}
	items, err := r.items(doc)
	if err != nil {
		return Delivery{}, fmt.Errorf("%w: %w", ErrInvalidItems, err)
	}
	return Delivery{ID: r.deliveryID(req.Header, doc), Items: items}, nil
}

// authorize checks credentials sent in headers (bearer, header) in constant
// time, and that an hmac-sha256 signature is there to check the body against, so
// a bad one is refused before the body is read. A route without
// credentials relies on loopback to keep strangers out, but any web page can
// make the user's browser post there. Browsers send Origin with every POST and
// webhook senders do not.
func (r *Route) authorize(h http.Header) error {
	ok := true
	switch r.spec.Auth.Type {
	case "hmac-sha256":
		_, ok = r.signature(h)
	case "bearer":
		got, found := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
		ok = found && subtle.ConstantTimeCompare([]byte(got), r.secret) == 1
	case "none":
		ok = h.Get("Origin") == ""
	case "header":
		ok = subtle.ConstantTimeCompare([]byte(h.Get(r.spec.Auth.Header)), r.secret) == 1
	}
	if !ok {
		return ErrUnauthorized
	}
	return nil
}

// signature is the hmac-sha256 signature in h. ok is false if there is none or it
// cannot be one.
func (r *Route) signature(h http.Header) (sig []byte, ok bool) {
	got, found := strings.CutPrefix(h.Get(r.spec.Auth.Header), r.spec.Auth.Prefix)
	sig, err := hex.DecodeString(got)
	return sig, found && err == nil && len(sig) == sha256.Size
}

// verify checks an hmac-sha256 signature over body in constant time.
func (r *Route) verify(h http.Header, body []byte) error {
	if r.spec.Auth.Type != "hmac-sha256" {
		return nil
	}
	sig, ok := r.signature(h)
	mac := hmac.New(sha256.New, r.secret)
	mac.Write(body)
	if !ok || !hmac.Equal(sig, mac.Sum(nil)) {
		return ErrUnauthorized
	}
	return nil
}

// deliveryID is the delivery's ID for dedupe, or "" when it has none.
func (r *Route) deliveryID(h http.Header, doc any) string {
	switch {
	case r.spec.DeliveryHeader != "":
		if id := h.Get(r.spec.DeliveryHeader); id != "" {
			return "header:" + id
		}
	case r.spec.DeliveryField != "":
		if v, ok := transition.Lookup(doc, r.spec.DeliveryField); ok && transition.String(v) != "" {
			return "field:" + transition.String(v)
		}
	}
	return ""
}

func (r *Route) items(doc any) ([]Item, error) {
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
		if !r.match.Holds(item) {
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
