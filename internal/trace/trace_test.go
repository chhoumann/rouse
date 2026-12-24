package trace

import (
	"bytes"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	spanID  = "00f067aa0ba902b7"
)

func TestParse(t *testing.T) {
	want := Context{TraceID: traceID, SpanID: spanID, Flags: "01"}
	valid := map[string]Context{
		"00-" + traceID + "-" + spanID + "-01":           want,
		"00-" + traceID + "-" + spanID + "-00":           {traceID, spanID, "00"},
		"00-" + traceID + "-" + spanID + "-ff":           want, // Only the sampled bit is kept.
		"00-" + traceID + "-" + spanID + "-03":           want,
		"00-" + traceID + "-" + spanID + "-fe":           {traceID, spanID, "00"},
		"00-" + traceID + "-" + spanID + "-10":           {traceID, spanID, "00"},
		"01-" + traceID + "-" + spanID + "-fe-future":    {traceID, spanID, "00"},
		"01-" + traceID + "-" + spanID + "-01":           want,
		"01-" + traceID + "-" + spanID + "-01-what-ever": want,
		"fe-" + traceID + "-" + spanID + "-01-":          want,
	}
	for in, want := range valid {
		if got, ok := Parse(in); !ok || got != want {
			t.Errorf("Parse(%q) = %+v, %v; want %+v", in, got, ok, want)
		}
		if out := "00-" + traceID + "-" + spanID + "-" + want.Flags; want.Traceparent() != out {
			t.Errorf("Parse(%q) goes on as %q, want %q", in, want.Traceparent(), out)
		}
	}
	for name, in := range map[string]string{
		"empty":                    "",
		"garbage":                  "not a traceparent",
		"dashes":                   strings.Repeat("-", 1000),
		"version ff":               "ff-" + traceID + "-" + spanID + "-01",
		"version not hex":          "0g-" + traceID + "-" + spanID + "-01",
		"uppercase version":        "0A-" + traceID + "-" + spanID + "-01",
		"long version":             "000-" + traceID + "-" + spanID + "-01",
		"extra field in 00":        "00-" + traceID + "-" + spanID + "-01-extra",
		"trailing dash in 00":      "00-" + traceID + "-" + spanID + "-01-",
		"three fields":             "00-" + traceID + "-" + spanID,
		"three fields in 01":       "01-" + traceID + "-" + spanID,
		"zero trace id":            "00-" + strings.Repeat("0", 32) + "-" + spanID + "-01",
		"zero parent id":           "00-" + traceID + "-" + strings.Repeat("0", 16) + "-01",
		"empty parent id":          "00-" + traceID + "--01",
		"uppercase trace id":       "00-" + strings.ToUpper(traceID) + "-" + spanID + "-01",
		"uppercase parent id":      "00-" + traceID + "-" + strings.ToUpper(spanID) + "-01",
		"uppercase flags":          "00-" + traceID + "-" + spanID + "-0A",
		"short trace id":           "00-" + traceID[1:] + "-" + spanID + "-01",
		"long parent id":           "00-" + traceID + "-0" + spanID + "-01",
		"flags not hex":            "00-" + traceID + "-" + spanID + "-0g",
		"one digit flags":          "00-" + traceID + "-" + spanID + "-1",
		"flags run on in 01":       "01-" + traceID + "-" + spanID + "-01.what",
		"space":                    " 00-" + traceID + "-" + spanID + "-01",
		"newline":                  "00-" + traceID + "-" + spanID + "-01\n",
		"non-ASCII digit in trace": "00-" + traceID[:29] + "٣" + "a" + "-" + spanID + "-01",
	} {
		if got, ok := Parse(in); ok {
			t.Errorf("%s: Parse(%q) = %+v, want it refused", name, in, got)
		}
		fresh := FromHeader(http.Header{Header: {in}})
		if !fresh.Valid() || fresh.SpanID != "" || fresh.Flags != "01" || fresh.TraceID == traceID {
			t.Errorf("%s: FromHeader = %+v, want a new trace", name, fresh)
		}
	}
}

func TestFromHeader(t *testing.T) {
	value := "00-" + traceID + "-" + spanID + "-00"
	h := http.Header{}
	h.Set("traceparent", value)
	if got := FromHeader(h); got.Traceparent() != value {
		t.Fatalf("FromHeader = %+v", got)
	}
	h.Add("traceparent", value)
	if got := FromHeader(h); got.TraceID == traceID || !got.Valid() {
		t.Fatalf("two traceparent headers gave %+v, want a new trace", got)
	}
	if a, b := FromHeader(nil), FromHeader(nil); !a.Valid() || a == b {
		t.Fatalf("no header gave %+v, then %+v", a, b)
	}
}

func TestChild(t *testing.T) {
	root := New()
	a, b := root.Child(), root.Child()
	if a.TraceID != root.TraceID || a.Flags != root.Flags || a.SpanID == b.SpanID || !isID(a.SpanID, 16) {
		t.Fatalf("children of %+v: %+v, %+v", root, a, b)
	}
	if got, ok := Parse(a.Traceparent()); !ok || got != a {
		t.Fatalf("Parse(%q) = %+v, %v", a.Traceparent(), got, ok)
	}
}

func TestTraceparentNeedsASpan(t *testing.T) {
	for _, c := range []Context{{}, New(), {TraceID: "x", SpanID: spanID, Flags: "01"}} {
		if got := c.Traceparent(); got != "" {
			t.Errorf("%+v.Traceparent() = %q, want none", c, got)
		}
	}
}

func TestOrNew(t *testing.T) {
	for _, bad := range []Context{{}, {TraceID: traceID}, {TraceID: traceID, SpanID: "x", Flags: "01"}, {SpanID: spanID, Flags: "01"}, {traceID, spanID, "ff"}} {
		if got := bad.OrNew(); !got.Valid() || got.SpanID != "" || got.TraceID == traceID {
			t.Errorf("%+v.OrNew() = %+v, want a new trace", bad, got)
		}
	}
	for _, good := range []Context{{traceID, spanID, "00"}, {traceID, "", "01"}} {
		if got := good.OrNew(); got != good {
			t.Errorf("%+v.OrNew() = %+v", good, got)
		}
	}
}

// Log consumers match on this exact shape.
func TestLogShape(t *testing.T) {
	c := Context{TraceID: traceID, SpanID: spanID, Flags: "01"}
	ids := `{"event":"trace.span","trace_id":"` + traceID + `","span_id":"` + spanID + `","parent_id":`
	for _, tc := range []struct {
		span Span
		want string
	}{
		{Span{Context: c, Op: OpIngress}, `"","op":"rouse.ingress","status":"ok","duration_ms":0}`},
		{Span{Context: c, Parent: "b7ad6b7169203331", Op: OpDeliver, Failed: true, Duration: 1234567 * time.Nanosecond, HTTPStatus: 503, Outcome: "dead"},
			`"b7ad6b7169203331","op":"rouse.deliver","status":"error","duration_ms":1.234,"http_status":503,"outcome":"dead"}`},
		{Span{Context: c, Op: OpQueue, Duration: -time.Hour}, `"","op":"rouse.queue","status":"ok","duration_ms":0}`},
	} {
		var buf bytes.Buffer
		NewLogger(&buf).Log(tc.span)
		if got := buf.String(); got != ids+tc.want+"\n" {
			t.Errorf("logged %s\nwant   %s", got, ids+tc.want)
		}
	}
	(*Logger)(nil).Log(Span{Context: c})
}

func TestConcurrentLinesStayWhole(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(&buf)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				l.Log(Span{Context: New().Child(), Op: OpQueue})
			}
		})
	}
	wg.Wait()
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 800 {
		t.Fatalf("%d lines, want 800", len(lines))
	}
	id := regexp.MustCompile(`^[0-9a-f]{32}$`)
	for _, line := range lines {
		var got struct {
			TraceID string `json:"trace_id"`
		}
		if err := json.Unmarshal([]byte(line), &got); err != nil || !id.MatchString(got.TraceID) {
			t.Fatalf("line %q: %v", line, err)
		}
	}
}
