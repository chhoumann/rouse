package daemon

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The tests here and in the store spend most of their time waiting for the disk,
// and one that runs alone makes all the others wait as well. Only a test that
// changes the environment or os.Stderr has to.
func TestDatabaseTestsRunInParallel(t *testing.T) {
	t.Parallel()
	processState := regexp.MustCompile(`t\.Setenv\(|os\.Stderr = `)
	topLevel := regexp.MustCompile(`(?ms)^func (Test\w+)\(t \*testing\.T\) \{\n(.*?)^\}`)
	for _, dir := range []string{".", "../store"} {
		files, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
		if err != nil || len(files) == 0 {
			t.Fatalf("no test files in %s (err %v)", dir, err)
		}
		for _, file := range files {
			src, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range topLevel.FindAllStringSubmatch(string(src), -1) {
				if !strings.HasPrefix(m[2], "\tt.Parallel()\n") && !processState.MatchString(m[2]) {
					t.Errorf("%s: %s must start with t.Parallel()", file, m[1])
				}
			}
		}
	}
}
