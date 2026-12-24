// Package trace carries W3C Trace Context (Level 1) through rouse and logs one
// JSON line per hop of a wake.
package trace

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Header is the W3C Trace Context header. Rouse always sends it itself.
const Header = "Traceparent"

// The only flag version 00 defines is the lowest bit, sampled. The others must be
// sent as zero.
const (
	sampled    = "01"
	notSampled = "00"
)

// Context names a position in a trace: the trace, and the span that the next
// hop is a child of. The zero Context is no trace at all.
type Context struct {
	TraceID string // 32 lowercase hex digits
	SpanID  string // 16 lowercase hex digits, or "" before the first span
	Flags   string // "01" when the caller may have recorded the trace, or "00"
}

// New starts a trace that has no span yet.
func New() Context { return Context{TraceID: randomHex(16), Flags: sampled} }

// Parse reads a traceparent header value. A version after 00 may append fields,
// which are ignored, as are flags other than sampled.
func Parse(s string) (Context, bool) {
	f := strings.SplitN(s, "-", 5)
	if len(f) < 4 || !isHex(f[0], 2) || f[0] == "ff" || f[0] == "00" && len(f) != 4 {
		return Context{}, false
	}
	if !isHex(f[3], 2) {
		return Context{}, false
	}
	c := Context{TraceID: f[1], SpanID: f[2], Flags: notSampled}
	if strings.Contains("13579bdf", f[3][1:]) {
		c.Flags = sampled
	}
	return c, c.SpanID != "" && c.Valid()
}

// FromHeader continues the trace of an incoming request. Without exactly one
// valid traceparent it starts a new one, as the specification asks.
func FromHeader(h http.Header) Context {
	if v := h.Values(Header); len(v) == 1 {
		if c, ok := Parse(v[0]); ok {
			return c
		}
	}
	return New()
}

// Valid reports whether c can be continued.
func (c Context) Valid() bool {
	return isID(c.TraceID, 32) && (c.SpanID == "" || isID(c.SpanID, 16)) && (c.Flags == sampled || c.Flags == notSampled)
}

// OrNew is c, or a new trace when c is not valid, as on rows stored before
// rouse kept traces.
func (c Context) OrNew() Context {
	if c.Valid() {
		return c
	}
	return New()
}

// Child is a new span in c's trace.
func (c Context) Child() Context {
	c.SpanID = randomHex(8)
	return c
}

// Traceparent is the header value that makes the receiver a child of c's span,
// or "" when c has none.
func (c Context) Traceparent() string {
	if !c.Valid() || c.SpanID == "" {
		return ""
	}
	return "00-" + c.TraceID + "-" + c.SpanID + "-" + c.Flags
}

func isHex(s string, n int) bool {
	return len(s) == n && strings.Trim(s, "0123456789abcdef") == ""
}

func isID(s string, n int) bool { return isHex(s, n) && strings.Trim(s, "0") != "" }

// randomHex returns n random bytes as hex. All zeros is not a valid ID.
func randomHex(n int) string {
	b := make([]byte, n)
	for {
		rand.Read(b) // never fails
		if s := hex.EncodeToString(b); isID(s, 2*n) {
			return s
		}
	}
}

// The hops of a wake, each the parent of the next.
const (
	OpIngress = "rouse.ingress" // a request, poll or expiry, up to its commit
	OpQueue   = "rouse.queue"   // from the commit to the start of a delivery
	OpDeliver = "rouse.deliver" // one attempt at the target
)

// Span is one finished hop.
type Span struct {
	Context        // the span itself
	Parent  string // the span it is a child of, or "" at the root
	Op      string
	Failed  bool
	// Duration is logged as 0 when negative, which a clock step can make it.
	Duration   time.Duration
	HTTPStatus int    // 0 without an HTTP response
	Outcome    string // what became of the hop, when Failed does not say it all
}

// Logger writes spans as JSON lines. A nil Logger drops them.
type Logger struct {
	mu sync.Mutex
	w  io.Writer
}

func NewLogger(w io.Writer) *Logger { return &Logger{w: w} }

// Log writes s in one Write call. Like slog, it ignores a failed write.
func (l *Logger) Log(s Span) {
	if l == nil {
		return
	}
	status := "ok"
	if s.Failed {
		status = "error"
	}
	line, err := json.Marshal(struct {
		Event      string  `json:"event"`
		TraceID    string  `json:"trace_id"`
		SpanID     string  `json:"span_id"`
		ParentID   string  `json:"parent_id"`
		Op         string  `json:"op"`
		Status     string  `json:"status"`
		DurationMS float64 `json:"duration_ms"`
		HTTPStatus int     `json:"http_status,omitempty"`
		Outcome    string  `json:"outcome,omitempty"`
	}{
		"trace.span", s.TraceID, s.SpanID, s.Parent, s.Op, status,
		float64(max(s.Duration, 0).Microseconds()) / 1000, s.HTTPStatus, s.Outcome,
	})
	if err != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.w.Write(append(line, '\n'))
}
