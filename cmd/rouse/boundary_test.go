package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/chhoumann/rouse/internal/api"
)

// last_error quotes what a polled endpoint or webhook receiver answered. Its
// bytes must not drive the operator's terminal or forge rows in a table.
func TestRemoteErrorTextCannotDriveTheTerminal(t *testing.T) {
	const hostile = "500: \x1b]52;c;ZXZpbA==\x07\u009b2J\nw_forged  active"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			w.WriteHeader(http.StatusBadGateway)
			json.NewEncoder(w).Encode(api.Error{Error: hostile})
		case r.URL.Path == "/api/v1/watches":
			json.NewEncoder(w).Encode([]api.Watch{{ID: "w_1", LastError: hostile}})
		case r.URL.Path == "/api/v1/outbox":
			json.NewEncoder(w).Encode([]api.OutboxRow{{ID: 1, LastError: hostile}})
		default:
			json.NewEncoder(w).Encode(api.Watch{ID: "w_1", LastError: hostile})
		}
	}))
	defer srv.Close()
	c := api.NewClient(srv.URL, "", "")
	for name, args := range map[string][]string{
		"list":   {},
		"show":   {"w_1"},
		"outbox": {},
		"watch":  {"http", "https://example.com", "--field", "s", "--target", "a"},
	} {
		var out bytes.Buffer
		err := clientCommands[name](context.Background(), c, args, &out)
		shown := out.String()
		if err != nil {
			shown += err.Error()
		}
		if !strings.Contains(shown, "500: ") {
			t.Fatalf("%s does not show the error: %q", name, shown)
		}
		if strings.ContainsAny(shown, "\x1b\x07\u009b") || strings.Contains(shown, "\nw_forged") {
			t.Errorf("%s prints the remote text raw: %q", name, shown)
		}
	}
}

// A ref stored before the daemon refused C1 control characters must not reach
// the terminal raw either.
func TestStoredRefCannotDriveTheTerminal(t *testing.T) {
	watch := api.Watch{ID: "w_1", Ref: "job\u009b2J"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/watches" {
			json.NewEncoder(w).Encode([]api.Watch{watch})
			return
		}
		json.NewEncoder(w).Encode(watch)
	}))
	defer srv.Close()
	for name, args := range map[string][]string{
		"list":  {},
		"show":  {"w_1"},
		"watch": {"http", "https://example.com", "--field", "s", "--target", "a"},
	} {
		var out bytes.Buffer
		if err := clientCommands[name](context.Background(), api.NewClient(srv.URL, "", ""), args, &out); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if shown := out.String(); !strings.Contains(shown, "job") || strings.Contains(shown, "\u009b") {
			t.Errorf("%s prints the ref raw: %q", name, shown)
		}
	}
}
