package daemon

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"text/template"
	"time"

	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

func TestExamplesLoad(t *testing.T) {
	for _, env := range []string{
		"T3_WAKE_URL", "T3_TOKEN", "T3_WAKE_SECRET", "BOT_WAKE_SECRET", "LOOKOUT_WEBHOOK_SECRET", "ALERTMANAGER_TOKEN",
	} {
		t.Setenv(env, "https://example.com/"+env)
	}
	paths, err := filepath.Glob("../../examples/*.yaml")
	if err != nil || len(paths) < 5 {
		t.Fatalf("found %d examples, err %v", len(paths), err)
	}
	errEnv := target.Envelope{
		EventID: 1, Subject: "github.pr:acme/app#1", WatchID: "w_1", Target: "test",
		Args:    map[string]string{"session": "orca_session_id:test", "thread": "t-1", "to": "me"},
		Summary: "github.pr:acme/app#1: poll error: GET https://api.github.com/repos/acme/app/pulls/1: 404 Not Found",
		Count:   1,
		Transition: transition.Transition{
			Kind:  transition.Error,
			State: map[string]any{},
			Error: "GET https://api.github.com/repos/acme/app/pulls/1: 404 Not Found",
			At:    time.Now().UTC(),
		},
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			cfg.DB = filepath.Join(t.TempDir(), "rouse.db")
			d, err := New(cfg, Options{Log: slog.New(slog.DiscardHandler), Spans: io.Discard})
			if err != nil {
				t.Fatal(err)
			}
			for name, tc := range cfg.Targets {
				for i, arg := range tc.Command {
					tmpl, err := template.New("arg").Option("missingkey=error").Parse(arg)
					if err != nil {
						t.Errorf("target %s command[%d]: %v", name, i, err)
						continue
					}
					if err := tmpl.Execute(io.Discard, errEnv); err != nil {
						t.Errorf("target %s command[%d] failed on kind:error envelope: %v", name, i, err)
					}
				}
			}
			d.Close()
		})
	}
}
