package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/chhoumann/rouse/internal/api"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *lockedBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

func (b *lockedBuffer) SliceFrom(offset int) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.buf.String()
	if offset >= len(s) {
		return ""
	}
	return s[offset:]
}

func parseLogRecords(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("parse log line %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

func findLogRecord(records []map[string]any, msg string) map[string]any {
	for i := len(records) - 1; i >= 0; i-- {
		if records[i]["msg"] == msg {
			return records[i]
		}
	}
	return nil
}

func writeSecretFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPerClientAPITokensConfigAndPrincipalLogging(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	dir := t.TempDir()
	tokFile := writeSecretFile(t, dir, "ci-runner.token", "ci-runner-secret-token\n")
	cfgPath := filepath.Join(dir, "rouse.yaml")
	cfgYAML := "targets:\n  a: {type: exec, command: [\"true\"]}\napi_tokens:\n  - name: ci-runner\n    token_file: " + tokFile + "\n"
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig rejected per-client api_tokens config: %v", err)
	}
	cfg.DB = filepath.Join(dir, "rouse.db")
	cfg.Listen = "127.0.0.1:0"
	var logs lockedBuffer
	d, err := New(cfg, Options{Version: "test", Log: slog.New(slog.NewJSONHandler(&logs, nil)), Spans: io.Discard})
	if err != nil {
		t.Fatalf("New failed with per-client api_tokens: %v", err)
	}
	defer d.Close()

	req, _ := http.NewRequest(http.MethodGet, "/api/v1/status", nil)
	req.Header.Set("Authorization", "Bearer ci-runner-secret-token")
	rec := httptest.NewRecorder()
	d.handler(true).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("per-client token request got status %d, want 200: %s", rec.Code, rec.Body.String())
	}
	records := parseLogRecords(t, logs.String())
	entry := findLogRecord(records, "api request")
	if entry == nil || entry["principal"] != "ci-runner" || entry["method"] != "GET" || entry["path"] != "/api/v1/status" || entry["status"] != float64(http.StatusOK) {
		t.Fatalf("unexpected api request log record: %+v (all: %s)", entry, logs.String())
	}
}

func TestPerClientPrincipalsE2EAndSymlinkTokenFile(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	dir := t.TempDir()

	ciToken := "tok_ci_runner_9f2a4c6e8b0d1f3a"
	workerToken := "tok_worker_a_7e5c3a1b9d8f6e4c"
	opsToken := "tok_ops_client_2b4d6f8a0c1e3a5b"

	ciFile := writeSecretFile(t, dir, "ci.token", ciToken+"\r\n")
	t.Setenv("ROUSE_TOKEN_WORKER_A", workerToken)

	// Simulate an agenix / credential mount symlink to a regular file.
	opsReal := writeSecretFile(t, dir, "ops.real", opsToken+"\n")
	opsLink := filepath.Join(dir, "ops.link")
	if err := os.Symlink(opsReal, opsLink); err != nil {
		t.Fatal(err)
	}

	var logs lockedBuffer
	opts := quiet()
	opts.Log = slog.New(slog.NewJSONHandler(&logs, nil))
	h := startIn(t, dir, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: ci-runner
    token_file: %q
  - name: worker-a
    token_env: ROUSE_TOKEN_WORKER_A
  - name: ops.client_1
    token_file: %q
`, ciFile, opsLink), opts)

	ctx := context.Background()
	clients := []struct {
		principal string
		token     string
	}{
		{"ci-runner", ciToken},
		{"worker-a", workerToken},
		{"ops.client_1", opsToken},
	}

	for _, tc := range clients {
		off := logs.Len()
		c := api.NewClient(h.base, tc.token, "")
		w, err := c.AddWatch(ctx, api.WatchSpec{
			Kind: "http.json", Ref: "http://127.0.0.1:1/x", Fields: map[string]string{"s": "s"}, Target: "a",
		}, api.AddWatchOptions{NoVerify: true})
		if err != nil {
			t.Fatalf("principal %s AddWatch: %v", tc.principal, err)
		}
		records := parseLogRecords(t, logs.SliceFrom(off))
		rec := findLogRecord(records, "api request")
		if rec == nil || rec["principal"] != tc.principal || rec["method"] != http.MethodPost || rec["path"] != "/api/v1/watches" || rec["status"] != float64(http.StatusCreated) {
			t.Fatalf("principal %s log record = %+v", tc.principal, rec)
		}

		off = logs.Len()
		if err := c.DeleteWatch(ctx, w.ID); err != nil {
			t.Fatalf("principal %s DeleteWatch: %v", tc.principal, err)
		}
		records = parseLogRecords(t, logs.SliceFrom(off))
		rec = findLogRecord(records, "api request")
		if rec == nil || rec["principal"] != tc.principal || rec["method"] != http.MethodDelete || rec["status"] != float64(http.StatusNoContent) {
			t.Fatalf("principal %s delete log record = %+v", tc.principal, rec)
		}
	}

	// Status response must not leak tokens or principal names.
	req, _ := http.NewRequest(http.MethodGet, h.base+"/api/v1/status", nil)
	req.Header.Set("Authorization", "Bearer "+ciToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	statusBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status got %d: %s", resp.StatusCode, statusBody)
	}
	for _, secret := range []string{ciToken, workerToken, opsToken, "ci-runner", "worker-a", "ops.client_1"} {
		if strings.Contains(string(statusBody), secret) {
			t.Fatalf("status endpoint leaked %q: %s", secret, statusBody)
		}
	}

	// Inspect the full cumulative log buffer across startup and every API call.
	allLogs := logs.String()
	for _, principal := range []string{"ci-runner", "worker-a", "ops.client_1"} {
		if !strings.Contains(allLogs, `"principal":"`+principal+`"`) {
			t.Fatalf("cumulative daemon logs missing principal %q", principal)
		}
	}
	for _, secret := range []string{ciToken, workerToken, opsToken} {
		if strings.Contains(allLogs, secret) {
			t.Fatalf("daemon logs leaked token %q", secret)
		}
	}
}

func TestPrincipalAttachedToRequestContext(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	t.Setenv("CTX_CLIENT_TOKEN", "ctx-client-secret-value")

	cfg := testConfig(t)
	cfg.APITokens = []APITokenConfig{{Name: "ops-client", TokenEnv: "CTX_CLIENT_TOKEN"}}
	d, err := New(cfg, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	var gotPrincipal string
	protected := d.requireToken(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPrincipal = PrincipalFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))

	req, _ := http.NewRequest(http.MethodGet, "/api/v1/status", nil)
	req.Header.Set("Authorization", "Bearer ctx-client-secret-value")
	rec := httptest.NewRecorder()
	protected.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || gotPrincipal != "ops-client" {
		t.Fatalf("got code=%d principal=%q, want 204 ops-client", rec.Code, gotPrincipal)
	}

	if p := PrincipalFromContext(context.Background()); p != "" {
		t.Fatalf("PrincipalFromContext(Background) = %q, want empty", p)
	}
}

func TestRevokeSinglePrincipalViaFlagAndRemoval(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	dir := t.TempDir()

	tokA := "tok_worker_a_active_1111"
	tokB := "tok_worker_b_revoked_2222"
	fileA := writeSecretFile(t, dir, "a.tok", tokA+"\n")
	fileB := writeSecretFile(t, dir, "b.tok", tokB+"\n")

	var logs lockedBuffer
	opts := quiet()
	opts.Log = slog.New(slog.NewJSONHandler(&logs, nil))

	// Step 1: revoke worker-b via revoked: true; worker-a continues working.
	h := startIn(t, dir, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: worker-a
    token_file: %q
  - name: worker-b
    token_file: %q
    revoked: true
`, fileA, fileB), opts)

	ctx := context.Background()
	if _, err := api.NewClient(h.base, tokA, "").Status(ctx); err != nil {
		t.Fatalf("active worker-a failed: %v", err)
	}

	off := logs.Len()
	req, _ := http.NewRequest(http.MethodGet, h.base+"/api/v1/status", nil)
	req.Header.Set("Authorization", "Bearer "+tokB)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked worker-b got %d, want 401", resp.StatusCode)
	}
	// Uniform 401 response body must not leak principal name or token.
	for _, forbidden := range []string{tokB, "worker-b", "worker-a", "revoked"} {
		if strings.Contains(string(body), forbidden) {
			t.Fatalf("401 response leaked %q: %s", forbidden, body)
		}
	}
	rec := findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api auth rejected")
	if rec == nil || rec["reason"] != authReasonRevoked || rec["principal"] != "worker-b" {
		t.Fatalf("revoked log record = %+v, want reason=revoked_token principal=worker-b", rec)
	}
	h.stop()

	// Step 2: remove worker-b from config entirely; worker-b stays rejected and worker-a works.
	h = startIn(t, dir, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: worker-a
    token_file: %q
`, fileA), opts)

	if _, err := api.NewClient(h.base, tokA, "").Status(ctx); err != nil {
		t.Fatalf("worker-a after worker-b removal failed: %v", err)
	}

	off = logs.Len()
	_, err = api.NewClient(h.base, tokB, "").Status(ctx)
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusUnauthorized {
		t.Fatalf("removed worker-b err = %v, want 401", err)
	}
	rec = findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api auth rejected")
	if rec == nil || rec["reason"] != authReasonInvalid {
		t.Fatalf("removed token log record = %+v, want reason=invalid_token", rec)
	}
	if _, hasPrincipal := rec["principal"]; hasPrincipal {
		t.Fatalf("unknown/removed token log should not include principal: %+v", rec)
	}
	for _, secret := range []string{tokA, tokB} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("cumulative logs leaked token %q", secret)
		}
	}
}

func TestDualModePhasedMigrationAndRevocationPrecedence(t *testing.T) {
	dir := t.TempDir()

	legacyTok := "tok_legacy_shared_aaaa1111"
	namedTok := "tok_ci_runner_bbbb2222"
	namedFile := writeSecretFile(t, dir, "ci-runner.tok", namedTok+"\n")
	legacyCopyFile := writeSecretFile(t, dir, "legacy-copy.tok", legacyTok+"\n")

	var logs lockedBuffer
	opts := quiet()
	opts.Log = slog.New(slog.NewJSONHandler(&logs, nil))
	ctx := context.Background()

	// Phase 1: dual-mode with legacy token + active named token.
	t.Setenv("ROUSE_TOKEN", legacyTok)
	h := startIn(t, dir, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: ci-runner
    token_file: %q
`, namedFile), opts)

	// Named client authenticates as ci-runner.
	off := logs.Len()
	if _, err := api.NewClient(h.base, namedTok, "").Status(ctx); err != nil {
		t.Fatalf("named client in dual-mode failed: %v", err)
	}
	if rec := findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api request"); rec == nil || rec["principal"] != "ci-runner" {
		t.Fatalf("named client log = %+v, want principal=ci-runner", rec)
	}

	// Legacy client still works and attributes distinctly as legacy.
	off = logs.Len()
	if _, err := api.NewClient(h.base, legacyTok, "").Status(ctx); err != nil {
		t.Fatalf("legacy client in dual-mode failed: %v", err)
	}
	if rec := findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api request"); rec == nil || rec["principal"] != LegacyPrincipal {
		t.Fatalf("legacy client log = %+v, want principal=%s", rec, LegacyPrincipal)
	}
	h.stop()

	// Phase 2: named token matching legacy token takes precedence over legacy.
	h = startIn(t, dir, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: migrated-client
    token_file: %q
`, legacyCopyFile), opts)
	off = logs.Len()
	if _, err := api.NewClient(h.base, legacyTok, "").Status(ctx); err != nil {
		t.Fatalf("active named token matching legacy failed: %v", err)
	}
	if rec := findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api request"); rec == nil || rec["principal"] != "migrated-client" {
		t.Fatalf("named-matching-legacy log = %+v, want principal=migrated-client", rec)
	}
	h.stop()

	// Phase 3: revoked named token MUST reject even when its value equals legacy token.
	h = startIn(t, dir, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: ci-runner
    token_file: %q
  - name: compromised-client
    token_file: %q
    revoked: true
`, namedFile, legacyCopyFile), opts)

	off = logs.Len()
	_, err := api.NewClient(h.base, legacyTok, "").Status(ctx)
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusUnauthorized {
		t.Fatalf("revoked token matching legacy err = %v, want 401", err)
	}
	if rec := findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api auth rejected"); rec == nil || rec["reason"] != authReasonRevoked || rec["principal"] != "compromised-client" {
		t.Fatalf("revoked-matching-legacy log = %+v, want reason=revoked_token principal=compromised-client", rec)
	}
	// Active named client still works.
	if _, err := api.NewClient(h.base, namedTok, "").Status(ctx); err != nil {
		t.Fatalf("ci-runner failed while compromised-client revoked: %v", err)
	}
	h.stop()

	// Phase 4: remove legacy token; only per-client tokens remain valid.
	t.Setenv("ROUSE_TOKEN", "")
	h = startIn(t, dir, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: ci-runner
    token_file: %q
`, namedFile), opts)

	if _, err := api.NewClient(h.base, namedTok, "").Status(ctx); err != nil {
		t.Fatalf("ci-runner after removing legacy failed: %v", err)
	}
	off = logs.Len()
	_, err = api.NewClient(h.base, legacyTok, "").Status(ctx)
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusUnauthorized {
		t.Fatalf("removed legacy token err = %v, want 401", err)
	}
	if rec := findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api auth rejected"); rec == nil || rec["reason"] != authReasonInvalid {
		t.Fatalf("removed legacy token log = %+v, want reason=invalid_token", rec)
	}
	for _, secret := range []string{legacyTok, namedTok} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("cumulative logs leaked token %q", secret)
		}
	}
}

func TestLegacySingleTokenModeBackwardCompatibility(t *testing.T) {
	t.Run("custom api_token_env", func(t *testing.T) {
		t.Setenv("ROUSE_TOKEN", "")
		t.Setenv("CUSTOM_ROUSE_TOKEN", "custom-legacy-token-9876")
		var logs lockedBuffer
		opts := quiet()
		opts.Log = slog.New(slog.NewJSONHandler(&logs, nil))

		h := startIn(t, t.TempDir(), `
api_token_env: CUSTOM_ROUSE_TOKEN
targets:
  a: {type: exec, command: ["true"]}
`, opts)

		if _, err := api.NewClient(h.base, "custom-legacy-token-9876", "").Status(context.Background()); err != nil {
			t.Fatalf("custom api_token_env failed: %v", err)
		}
		rec := findLogRecord(parseLogRecords(t, logs.String()), "api request")
		if rec == nil || rec["principal"] != LegacyPrincipal {
			t.Fatalf("custom legacy log = %+v, want principal=%s", rec, LegacyPrincipal)
		}
		if strings.Contains(logs.String(), "custom-legacy-token-9876") {
			t.Fatalf("logs leaked legacy token")
		}
	})

	t.Run("hyphenated api_token_env", func(t *testing.T) {
		t.Setenv("ROUSE_TOKEN", "")
		t.Setenv("API-TOKEN", "hyphenated-env-legacy-token")
		var logs lockedBuffer
		opts := quiet()
		opts.Log = slog.New(slog.NewJSONHandler(&logs, nil))

		h := startIn(t, t.TempDir(), `
api_token_env: API-TOKEN
targets:
  a: {type: exec, command: ["true"]}
`, opts)

		if _, err := api.NewClient(h.base, "hyphenated-env-legacy-token", "").Status(context.Background()); err != nil {
			t.Fatalf("hyphenated api_token_env failed: %v", err)
		}
		rec := findLogRecord(parseLogRecords(t, logs.String()), "api request")
		if rec == nil || rec["principal"] != LegacyPrincipal {
			t.Fatalf("hyphenated legacy log = %+v, want principal=%s", rec, LegacyPrincipal)
		}
		if strings.Contains(logs.String(), "hyphenated-env-legacy-token") {
			t.Fatalf("logs leaked legacy token")
		}
	})

	t.Run("legacy token with internal space", func(t *testing.T) {
		t.Setenv("ROUSE_TOKEN", "test legacy")
		var logs lockedBuffer
		opts := quiet()
		opts.Log = slog.New(slog.NewJSONHandler(&logs, nil))

		h := startIn(t, t.TempDir(), `
targets:
  a: {type: exec, command: ["true"]}
`, opts)

		for _, auth := range []string{"Bearer test legacy", "bearer   test legacy"} {
			off := logs.Len()
			req, _ := http.NewRequest(http.MethodGet, h.base+"/api/v1/status", nil)
			req.Header.Set("Authorization", auth)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("Authorization %q: got %d, want 200", auth, resp.StatusCode)
			}
			rec := findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api request")
			if rec == nil || rec["principal"] != LegacyPrincipal {
				t.Fatalf("legacy space token log = %+v, want principal=%s", rec, LegacyPrincipal)
			}
		}
		if strings.Contains(logs.String(), "test legacy") {
			t.Fatalf("logs leaked legacy token")
		}
	})

	t.Run("legacy token with leading space fails closed at startup", func(t *testing.T) {
		const secret = " leading-space-legacy-secret"
		t.Setenv("ROUSE_TOKEN", secret)
		d, err := New(testConfig(t), quiet())
		if err == nil {
			d.Close()
			t.Fatalf("New accepted legacy token with leading space")
		}
		if strings.Contains(err.Error(), "leading-space-legacy-secret") {
			t.Errorf("startup error leaked legacy token: %v", err)
		}
	})
}

func TestAllRevokedRegistryStillEnforces401Not403(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	t.Setenv("ONLY_REVOKED_TOK", "tok_only_revoked_5555")
	var logs lockedBuffer
	opts := quiet()
	opts.Log = slog.New(slog.NewJSONHandler(&logs, nil))

	h := startIn(t, t.TempDir(), `
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: retired-client
    token_env: ONLY_REVOKED_TOK
    revoked: true
`, opts)

	for _, tc := range []struct {
		name       string
		auth       string
		wantReason string
		wantPrinc  string
	}{
		{"revoked token", "Bearer tok_only_revoked_5555", authReasonRevoked, "retired-client"},
		{"other token", "Bearer tok_some_other_6666", authReasonInvalid, ""},
		{"missing header", "", authReasonMissing, ""},
	} {
		off := logs.Len()
		req, _ := http.NewRequest(http.MethodGet, h.base+"/api/v1/status", nil)
		if tc.auth != "" {
			req.Header.Set("Authorization", tc.auth)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s: got %d, want 401", tc.name, resp.StatusCode)
		}
		rec := findLogRecord(parseLogRecords(t, logs.SliceFrom(off)), "api auth rejected")
		if rec == nil || rec["reason"] != tc.wantReason {
			t.Errorf("%s: log = %+v, want reason=%s", tc.name, rec, tc.wantReason)
		}
		if tc.wantPrinc != "" && rec["principal"] != tc.wantPrinc {
			t.Errorf("%s: log principal = %v, want %s", tc.name, rec["principal"], tc.wantPrinc)
		}
	}
}

func TestAPITokenValidationFailClosedAndNoSecretLeakage(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	dir := t.TempDir()

	validTokA := "valid_tok_alpha_12345"
	validTokB := "valid_tok_beta_67890"
	fileValidA := writeSecretFile(t, dir, "valid-a.tok", validTokA+"\n")
	fileValidADup := writeSecretFile(t, dir, "valid-a-dup.tok", validTokA+"\r\n")
	fileEmpty := writeSecretFile(t, dir, "empty.tok", "")
	fileNewlinesOnly := writeSecretFile(t, dir, "newlines.tok", "\r\n\n")
	fileSpacesOnly := writeSecretFile(t, dir, "spaces.tok", "   \t  \n")
	fileTrailingSpace := writeSecretFile(t, dir, "trailing-space.tok", "secret_trailing_space_xyz \n")
	fileMultiline := writeSecretFile(t, dir, "multiline.tok", "secret_line_one_xyz\nsecret_line_two_xyz\n")
	fileInvalidUTF8 := writeSecretFile(t, dir, "bad-utf8.tok", "secret_utf8_\xff\xfe")

	subDir := filepath.Join(dir, "subdir")
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dirLink := filepath.Join(dir, "subdir.link")
	if err := os.Symlink(subDir, dirLink); err != nil {
		t.Fatal(err)
	}
	fifoPath := filepath.Join(dir, "named.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("VALID_ENV_A", validTokA)
	t.Setenv("VALID_ENV_B", validTokB)
	t.Setenv("EMPTY_ENV", "")
	t.Setenv("SPACES_ENV", "   \t ")
	t.Setenv("CONTROL_ENV", "secret_with_newline_xyz\nmore")
	t.Setenv("PAD_ENV", " secret_padded_xyz ")

	pastedSecret := "sk-live-do-not-leak-9876543210"

	cases := []struct {
		name   string
		tokens []APITokenConfig
		noLeak []string
	}{
		{
			name:   "empty principal name",
			tokens: []APITokenConfig{{Name: "", TokenFile: fileValidA}},
		},
		{
			name:   "whitespace-only principal name",
			tokens: []APITokenConfig{{Name: "   ", TokenFile: fileValidA}},
		},
		{
			name:   "leading space principal name",
			tokens: []APITokenConfig{{Name: " ci-runner", TokenFile: fileValidA}},
		},
		{
			name:   "trailing space principal name",
			tokens: []APITokenConfig{{Name: "ci-runner ", TokenFile: fileValidA}},
		},
		{
			name:   "space inside principal name",
			tokens: []APITokenConfig{{Name: "ci runner", TokenFile: fileValidA}},
		},
		{
			name:   "newline in principal name",
			tokens: []APITokenConfig{{Name: "ci\nrunner", TokenFile: fileValidA}},
		},
		{
			name:   "ansi escape in principal name",
			tokens: []APITokenConfig{{Name: "ci\x1brunner", TokenFile: fileValidA}},
		},
		{
			name:   "reserved legacy principal name",
			tokens: []APITokenConfig{{Name: "legacy", TokenFile: fileValidA}},
		},
		{
			name:   "reserved legacy principal name uppercase",
			tokens: []APITokenConfig{{Name: "LEGACY", TokenFile: fileValidA}},
		},
		{
			name: "duplicate principal name",
			tokens: []APITokenConfig{
				{Name: "worker-a", TokenEnv: "VALID_ENV_A"},
				{Name: "worker-a", TokenEnv: "VALID_ENV_B"},
			},
			noLeak: []string{validTokA, validTokB},
		},
		{
			name: "duplicate token across principals (env and file)",
			tokens: []APITokenConfig{
				{Name: "worker-a", TokenEnv: "VALID_ENV_A"},
				{Name: "worker-b", TokenFile: fileValidADup},
			},
			noLeak: []string{validTokA},
		},
		{
			name: "duplicate token across active and revoked principals",
			tokens: []APITokenConfig{
				{Name: "worker-a", TokenFile: fileValidA},
				{Name: "worker-b", TokenFile: fileValidADup, Revoked: true},
			},
			noLeak: []string{validTokA},
		},
		{
			name:   "neither token_env nor token_file",
			tokens: []APITokenConfig{{Name: "worker-a"}},
		},
		{
			name:   "both token_env and token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenEnv: "VALID_ENV_A", TokenFile: fileValidA}},
			noLeak: []string{validTokA},
		},
		{
			name:   "invalid token_env with raw secret",
			tokens: []APITokenConfig{{Name: "worker-a", TokenEnv: pastedSecret}},
			noLeak: []string{pastedSecret},
		},
		{
			name:   "unset token_env",
			tokens: []APITokenConfig{{Name: "worker-a", TokenEnv: "UNSET_ROUSE_API_TOKEN_XYZ"}},
		},
		{
			name:   "empty token_env",
			tokens: []APITokenConfig{{Name: "worker-a", TokenEnv: "EMPTY_ENV"}},
		},
		{
			name:   "whitespace-only token_env",
			tokens: []APITokenConfig{{Name: "worker-a", TokenEnv: "SPACES_ENV"}},
		},
		{
			name:   "control char in token_env",
			tokens: []APITokenConfig{{Name: "worker-a", TokenEnv: "CONTROL_ENV"}},
			noLeak: []string{"secret_with_newline_xyz"},
		},
		{
			name:   "padded whitespace in token_env",
			tokens: []APITokenConfig{{Name: "worker-a", TokenEnv: "PAD_ENV"}},
			noLeak: []string{"secret_padded_xyz"},
		},
		{
			name:   "relative token_file with raw secret",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: pastedSecret}},
			noLeak: []string{pastedSecret},
		},
		{
			name:   "token_file with NUL byte",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: "/tmp/" + pastedSecret + "\x00"}},
			noLeak: []string{pastedSecret},
		},
		{
			name:   "missing token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: filepath.Join(dir, "does-not-exist.tok")}},
		},
		{
			name:   "revoked principal with missing token_file still fails closed",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: filepath.Join(dir, "missing-revoked.tok"), Revoked: true}},
		},
		{
			name:   "directory as token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: subDir}},
		},
		{
			name:   "symlink to directory as token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: dirLink}},
		},
		{
			name:   "fifo as token_file does not hang and fails closed",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: fifoPath}},
		},
		{
			name:   "empty token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: fileEmpty}},
		},
		{
			name:   "newlines-only token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: fileNewlinesOnly}},
		},
		{
			name:   "whitespace-only token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: fileSpacesOnly}},
		},
		{
			name:   "trailing space in token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: fileTrailingSpace}},
			noLeak: []string{"secret_trailing_space_xyz"},
		},
		{
			name:   "multiline token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: fileMultiline}},
			noLeak: []string{"secret_line_one_xyz", "secret_line_two_xyz"},
		},
		{
			name:   "invalid utf8 token_file",
			tokens: []APITokenConfig{{Name: "worker-a", TokenFile: fileInvalidUTF8}},
			noLeak: []string{"secret_utf8_"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(t)
			cfg.APITokens = tc.tokens
			d, err := New(cfg, quiet())
			if err == nil {
				d.Close()
				t.Fatalf("New accepted invalid api_tokens config")
			}
			for _, secret := range tc.noLeak {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("validation error leaked %q: %v", secret, err)
				}
			}
		})
	}
}

func TestAPIDisabledLogsReasonWithoutLeakingAuthorization(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	var logs lockedBuffer
	cfg := testConfig(t)
	d, err := New(cfg, Options{Version: "test", Log: slog.New(slog.NewJSONHandler(&logs, nil)), Spans: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	sentSecret := "tok_sent_while_api_disabled_12345"
	req, _ := http.NewRequest(http.MethodGet, "/api/v1/status", nil)
	req.Header.Set("Authorization", "Bearer "+sentSecret)
	rec := httptest.NewRecorder()
	d.handler(true).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	if strings.Contains(rec.Body.String(), sentSecret) || strings.Contains(logs.String(), sentSecret) {
		t.Fatalf("secret leaked while API disabled")
	}
	entry := findLogRecord(parseLogRecords(t, logs.String()), "api auth rejected")
	if entry == nil || entry["reason"] != authReasonAPIDisabled {
		t.Fatalf("log = %+v, want reason=%s", entry, authReasonAPIDisabled)
	}
}

func TestLoadConfigRejectsUnknownPlaintextTokenField(t *testing.T) {
	t.Parallel()
	cfgPath := writeSecretFile(t, t.TempDir(), "rouse.yaml", `
targets:
  a: {type: exec, command: ["true"]}
api_tokens:
  - name: ci-runner
    token: raw-plaintext-should-be-rejected
`)
	if _, err := LoadConfig(cfgPath); err == nil {
		t.Fatalf("LoadConfig accepted unknown plaintext token field")
	}
}

func TestAuthHeaderEdgeCasesAndZeroSecretLeakage(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	shortTok := "s1"
	longTok := "tok_long_principal_0123456789abcdef0123456789abcdef"
	revokedTok := "tok_revoked_principal_fedcba9876543210"
	wrongTok := "tok_wrong_secret_should_never_appear_in_logs"

	t.Setenv("EDGE_SHORT", shortTok)
	t.Setenv("EDGE_LONG", longTok)
	t.Setenv("EDGE_REVOKED", revokedTok)

	var logs lockedBuffer
	cfg := testConfig(t)
	cfg.APITokens = []APITokenConfig{
		{Name: "short-client", TokenEnv: "EDGE_SHORT"},
		{Name: "long-client", TokenEnv: "EDGE_LONG"},
		{Name: "revoked-client", TokenEnv: "EDGE_REVOKED", Revoked: true},
	}
	d, err := New(cfg, Options{Version: "test", Log: slog.New(slog.NewJSONHandler(&logs, nil)), Spans: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Verify registry stores digests only, not raw tokens.
	regDump := fmt.Sprintf("%#v", d.tokens)
	for _, secret := range []string{shortTok, longTok, revokedTok} {
		if strings.Contains(regDump, secret) {
			t.Fatalf("tokenRegistry retained raw token %q", secret)
		}
	}

	h := d.handler(true)
	cases := []struct {
		name       string
		headers    []string
		wantCode   int
		wantReason string
		wantPrinc  string
	}{
		{"missing header", nil, http.StatusUnauthorized, authReasonMissing, ""},
		{"empty header", []string{""}, http.StatusUnauthorized, authReasonMissing, ""},
		{"whitespace-only header", []string{"   "}, http.StatusUnauthorized, authReasonMissing, ""},
		{"empty bearer value", []string{"Bearer "}, http.StatusUnauthorized, authReasonMissing, ""},
		{"bearer followed by spaces only", []string{"Bearer   "}, http.StatusUnauthorized, authReasonMissing, ""},
		{"bearer without space", []string{"Bearer"}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"bearer with tab separator", []string{"Bearer\t" + longTok}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"raw token without prefix", []string{longTok}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"wrong scheme", []string{"Basic dXNlcjpwYXNz"}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"lowercase bearer scheme", []string{"bearer " + longTok}, http.StatusOK, "", "long-client"},
		{"uppercase bearer scheme", []string{"BEARER " + longTok}, http.StatusOK, "", "long-client"},
		{"mixed case bearer scheme", []string{"bEaReR " + longTok}, http.StatusOK, "", "long-client"},
		{"multiple separator spaces", []string{"Bearer   " + longTok}, http.StatusOK, "", "long-client"},
		{"lowercase bearer with multiple spaces", []string{"bearer   " + longTok}, http.StatusOK, "", "long-client"},
		// Direct Handler.ServeHTTP tests: unlike HTTP/1.1 wire parsing (where
		// net/http trims surrounding OWS per RFC 9110 §5.5), direct calls pass
		// header values verbatim, and trailing whitespace must not match.
		{"direct handler trailing space", []string{"Bearer " + longTok + " "}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"leading tab padding", []string{"Bearer \t" + longTok}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"direct handler trailing tab", []string{"Bearer " + longTok + "\t"}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"wrong token", []string{"Bearer " + wrongTok}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"duplicate headers even with valid first", []string{"Bearer " + longTok, "Bearer " + shortTok}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"duplicate headers with bad first", []string{"Bearer " + wrongTok, "Bearer " + longTok}, http.StatusUnauthorized, authReasonInvalid, ""},
		{"revoked token", []string{"Bearer " + revokedTok}, http.StatusUnauthorized, authReasonRevoked, "revoked-client"},
		{"valid short token", []string{"Bearer " + shortTok}, http.StatusOK, "", "short-client"},
		{"valid long token", []string{"Bearer " + longTok}, http.StatusOK, "", "long-client"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			off := logs.Len()
			req, _ := http.NewRequest(http.MethodGet, "/api/v1/status?secret_query=do_not_log_query_param", nil)
			for _, hv := range tc.headers {
				req.Header.Add("Authorization", hv)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantCode, rec.Body.String())
			}

			logOut := logs.SliceFrom(off)
			bodyOut := rec.Body.String()

			// Neither logs nor HTTP bodies may ever leak tokens, Authorization headers, or query params.
			for _, secret := range []string{shortTok, longTok, revokedTok, wrongTok, "dXNlcjpwYXNz", "do_not_log_query_param"} {
				if len(secret) > 2 {
					if strings.Contains(logOut, secret) {
						t.Errorf("logs leaked %q: %s", secret, logOut)
					}
					if strings.Contains(bodyOut, secret) {
						t.Errorf("response body leaked %q: %s", secret, bodyOut)
					}
				}
			}
			if tc.wantCode == http.StatusUnauthorized {
				for _, princ := range []string{"short-client", "long-client", "revoked-client"} {
					if strings.Contains(bodyOut, princ) {
						t.Errorf("401 response body enumerated principal %q: %s", princ, bodyOut)
					}
				}
				entry := findLogRecord(parseLogRecords(t, logOut), "api auth rejected")
				if entry == nil || entry["reason"] != tc.wantReason {
					t.Fatalf("rejection log = %+v, want reason=%s", entry, tc.wantReason)
				}
				if tc.wantPrinc != "" && entry["principal"] != tc.wantPrinc {
					t.Fatalf("rejection log principal = %v, want %s", entry["principal"], tc.wantPrinc)
				}
				if tc.wantPrinc == "" {
					if _, has := entry["principal"]; has {
						t.Fatalf("unexpected principal on non-revoked rejection: %+v", entry)
					}
				}
			} else {
				entry := findLogRecord(parseLogRecords(t, logOut), "api request")
				if entry == nil || entry["principal"] != tc.wantPrinc || entry["path"] != "/api/v1/status" {
					t.Fatalf("success log = %+v, want principal=%s", entry, tc.wantPrinc)
				}
			}
		})
	}

	// Over HTTP/1.1, net/http trims surrounding OWS on header field values per
	// RFC 9110 §5.5, while non-OWS whitespace between Bearer and the token stays rejected.
	t.Run("http wire trims surrounding OWS", func(t *testing.T) {
		srv := httptest.NewServer(h)
		defer srv.Close()
		for _, tc := range []struct {
			name     string
			auth     string
			wantCode int
		}{
			{"trailing OWS space", "Bearer " + longTok + " ", http.StatusOK},
			{"trailing OWS tab", "Bearer " + longTok + "\t", http.StatusOK},
			{"internal tab still rejected", "Bearer \t" + longTok, http.StatusUnauthorized},
		} {
			req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/status", nil)
			req.Header.Set("Authorization", tc.auth)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.wantCode {
				t.Errorf("%s: wire status = %d, want %d", tc.name, resp.StatusCode, tc.wantCode)
			}
		}
	})
}

// A principal is an identity from elsewhere, such as an email address or a path,
// and only has to stay one word in the log.
func TestPrincipalNamesAndTokenFilesOfAnyShape(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	dir := t.TempDir()
	names := []string{"alice@example.com", "bot:watchbot", "org/service", "-dash", ".dot", "_under", "client-é"}
	var configured []APITokenConfig
	for i, name := range names {
		// Longer than 64 KiB: the operator's file is as long as they make it.
		token := strings.Repeat(string(rune('a'+i)), 70<<10)
		configured = append(configured, APITokenConfig{Name: name, TokenFile: writeSecretFile(t, dir, strconv.Itoa(i), token+"\n")})
	}
	reg, err := newTokenRegistry("ROUSE_TOKEN", configured)
	if err != nil {
		t.Fatal(err)
	}
	for i, name := range names {
		if res := reg.authenticate([]string{"Bearer " + strings.Repeat(string(rune('a'+i)), 70<<10)}); !res.ok || res.principal != name {
			t.Errorf("%s: %+v", name, res)
		}
	}
	for _, name := range []string{"", "a b", "a\tb", "a\u00a0b", "a\x00b", "a\x7fb", "a\xffb", "Legacy"} {
		if _, err := newTokenRegistry("ROUSE_TOKEN", []APITokenConfig{{Name: name, TokenFile: configured[0].TokenFile}}); err == nil {
			t.Errorf("the name %q was accepted", name)
		}
	}
}
