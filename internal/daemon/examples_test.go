package daemon

import (
	"log/slog"
	"path/filepath"
	"testing"
)

// TestExamplesLoad starts a daemon from every example config, so the
// examples in the repo stay valid as the schema changes.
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
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			cfg.DB = filepath.Join(t.TempDir(), "rouse.db")
			d, err := New(cfg, Options{Log: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatal(err)
			}
			d.store.Close()
		})
	}
}
