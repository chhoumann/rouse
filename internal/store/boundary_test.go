package store

import (
	"os"
	"path/filepath"
	"testing"
)

// The database holds the headers of API watches and whatever private
// repositories report, and ~/.rouse is often world-readable.
func TestDatabaseIsPrivateToItsOwner(t *testing.T) {
	fresh := filepath.Join(t.TempDir(), "rouse.db")
	old := filepath.Join(t.TempDir(), "rouse.db")
	if err := os.WriteFile(old, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(old, 0o644); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{"new": fresh, "created by an older rouse": old} {
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, suffix := range []string{"", "-wal", "-shm"} {
			fi, err := os.Stat(path + suffix)
			if err != nil {
				t.Fatal(err)
			}
			if mode := fi.Mode().Perm(); mode&0o077 != 0 {
				t.Errorf("%s database: rouse.db%s has mode %o, open to other users", name, suffix, mode)
			}
		}
		s.Close()
	}
}
