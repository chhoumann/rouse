package store

import (
	"os"
	"path/filepath"
	"testing"
)

// The database holds the headers of API watches and whatever private
// repositories report, and ~/.rouse is often world-readable.
func TestDatabaseIsPrivateToItsOwner(t *testing.T) {
	t.Parallel()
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

// SQLite keeps the -wal and -shm files next to the real database, so a crash
// under an older rouse can leave them readable behind a symlink.
func TestSymlinkedDatabaseIsPrivateToItsOwner(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "real.db")
	link := filepath.Join(t.TempDir(), "rouse.db")
	// Holding the database open keeps its -wal and -shm files around.
	holder, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	files := []string{path, path + "-wal", path + "-shm"}
	for _, name := range files {
		if err := os.Chmod(name, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	s, err := Open(link)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, name := range files {
		fi, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if mode := fi.Mode().Perm(); mode != 0o600 {
			t.Errorf("opened through a symlink, %s has mode %o, want 600", filepath.Base(name), mode)
		}
	}
}
