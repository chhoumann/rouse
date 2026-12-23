package daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode"
	"unicode/utf8"
)

const (
	// LegacyPrincipal is the principal attributed to requests authenticated
	// with the legacy single token (api_token_env / ROUSE_TOKEN). It is
	// reserved so no named principal in api_tokens can collide with it.
	LegacyPrincipal = "legacy"

	// maxTokenFileBytes matches standard HTTP header limits so a misconfigured
	// token_file cannot pull an unbounded file into memory.
	maxTokenFileBytes = 64 << 10

	authReasonAPIDisabled = "api_disabled"
	authReasonMissing     = "missing_token"
	authReasonInvalid     = "invalid_token"
	authReasonRevoked     = "revoked_token"
)

type principalContextKey struct{}

// PrincipalFromContext returns the authenticated HTTP API client principal
// attached to ctx, or "" when none is present (such as Unix socket requests).
func PrincipalFromContext(ctx context.Context) string {
	p, _ := ctx.Value(principalContextKey{}).(string)
	return p
}

func withPrincipal(ctx context.Context, principal string) context.Context {
	return context.WithValue(ctx, principalContextKey{}, principal)
}

type tokenEntry struct {
	principal string
	digest    [sha256.Size]byte
	revoked   bool
}

// tokenRegistry authenticates HTTP API bearer tokens against fixed-length
// SHA-256 digests so the daemon's in-memory registry does not retain raw tokens.
type tokenRegistry struct {
	entries    []tokenEntry
	hasLegacy  bool
	legacyHash [sha256.Size]byte
}

type authResult struct {
	ok        bool
	principal string
	reason    string
}

func newTokenRegistry(legacyEnv string, configured []APITokenConfig) (*tokenRegistry, error) {
	reg := &tokenRegistry{
		entries: make([]tokenEntry, 0, len(configured)),
	}

	// Preserve backward-compatible lookup for the legacy api_token_env path
	// (including non-POSIX env names and legacy token values containing internal
	// spaces). Reject tokens starting with an ASCII space because RFC 9110 /
	// RFC 6750 1*SP separator parsing makes them unreachable over Bearer auth.
	if raw := os.Getenv(legacyEnv); raw != "" {
		if raw[0] == ' ' {
			return nil, fmt.Errorf("api_token_env $%s: legacy token must not start with a space", legacyEnv)
		}
		rawBytes := []byte(raw)
		reg.legacyHash = sha256.Sum256(rawBytes)
		reg.hasLegacy = true
		clear(rawBytes)
	}

	seenNames := make(map[string]struct{}, len(configured))
	seenDigests := make(map[[sha256.Size]byte]string, len(configured))

	for i, tc := range configured {
		if tc.Name == "" {
			return nil, fmt.Errorf("api_tokens[%d]: name is required", i)
		}
		if !isValidPrincipalName(tc.Name) {
			return nil, fmt.Errorf("api_tokens[%d]: invalid principal name %q: must start with an ASCII letter or digit and contain only ASCII letters, digits, '.', '_', or '-'", i, tc.Name)
		}
		if strings.EqualFold(tc.Name, LegacyPrincipal) {
			return nil, fmt.Errorf("api_tokens[%d]: principal name %q is reserved", i, tc.Name)
		}
		if _, dup := seenNames[tc.Name]; dup {
			return nil, fmt.Errorf("api_tokens[%d]: duplicate principal name %q", i, tc.Name)
		}
		seenNames[tc.Name] = struct{}{}

		if tc.TokenEnv != "" && tc.TokenFile != "" {
			return nil, fmt.Errorf("api_tokens[%d] (%s): set token_env or token_file, not both", i, tc.Name)
		}
		if tc.TokenEnv == "" && tc.TokenFile == "" {
			return nil, fmt.Errorf("api_tokens[%d] (%s): set token_env or token_file", i, tc.Name)
		}

		var digest [sha256.Size]byte
		var err error
		if tc.TokenEnv != "" {
			digest, err = hashTokenFromEnv(tc.TokenEnv)
		} else {
			digest, err = hashTokenFromFile(tc.TokenFile)
		}
		if err != nil {
			return nil, fmt.Errorf("api_tokens[%d] (%s): %w", i, tc.Name, err)
		}

		if other, dup := seenDigests[digest]; dup {
			return nil, fmt.Errorf("api_tokens[%d] (%s): duplicate token value (already assigned to %q)", i, tc.Name, other)
		}
		seenDigests[digest] = tc.Name

		reg.entries = append(reg.entries, tokenEntry{
			principal: tc.Name,
			digest:    digest,
			revoked:   tc.Revoked,
		})
	}

	return reg, nil
}

func (r *tokenRegistry) configured() bool {
	return r != nil && (len(r.entries) > 0 || r.hasLegacy)
}

// authenticate validates Authorization header values in constant time across
// all configured digests without early exit. Named principals take precedence
// over the legacy token, and a revoked named principal is always rejected even
// when its token matches the legacy token.
func (r *tokenRegistry) authenticate(authVals []string) authResult {
	if len(authVals) == 0 {
		return authResult{reason: authReasonMissing}
	}
	if len(authVals) > 1 {
		return authResult{reason: authReasonInvalid}
	}
	got, reason := parseBearerToken(authVals[0])
	if reason != "" {
		return authResult{reason: reason}
	}

	gotHash := sha256.Sum256([]byte(got))
	matchedIdx := -1
	for i := range r.entries {
		eq := subtle.ConstantTimeCompare(gotHash[:], r.entries[i].digest[:])
		matchedIdx = subtle.ConstantTimeSelect(eq, i, matchedIdx)
	}
	legacyMatch := 0
	if r.hasLegacy {
		legacyMatch = subtle.ConstantTimeCompare(gotHash[:], r.legacyHash[:])
	}

	if matchedIdx >= 0 {
		entry := r.entries[matchedIdx]
		if entry.revoked {
			return authResult{principal: entry.principal, reason: authReasonRevoked}
		}
		return authResult{ok: true, principal: entry.principal}
	}
	if legacyMatch == 1 {
		return authResult{ok: true, principal: LegacyPrincipal}
	}
	return authResult{reason: authReasonInvalid}
}

// parseBearerToken parses an HTTP Authorization header per RFC 9110 §11.1 and
// RFC 6750 §2.1: case-insensitive "Bearer" scheme followed by one or more
// ASCII spaces (1*SP) and the credential value.
func parseBearerToken(header string) (token string, reason string) {
	if strings.TrimSpace(header) == "" {
		return "", authReasonMissing
	}
	const scheme = "Bearer"
	if len(header) < len(scheme) || !strings.EqualFold(header[:len(scheme)], scheme) {
		return "", authReasonInvalid
	}
	rest := header[len(scheme):]
	if rest == "" || rest[0] != ' ' {
		return "", authReasonInvalid
	}
	token = strings.TrimLeft(rest, " ")
	if token == "" {
		return "", authReasonMissing
	}
	return token, ""
}

func hashTokenFromEnv(envName string) ([sha256.Size]byte, error) {
	if !isValidEnvName(envName) {
		return [sha256.Size]byte{}, errors.New("invalid token_env: want a valid environment variable name")
	}
	raw, ok := os.LookupEnv(envName)
	if !ok || raw == "" {
		return [sha256.Size]byte{}, fmt.Errorf("token_env $%s is unset or empty", envName)
	}
	rawBytes := []byte(raw)
	defer clear(rawBytes)
	if err := validateTokenBytes(rawBytes); err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("token_env $%s: %w", envName, err)
	}
	return sha256.Sum256(rawBytes), nil
}

func hashTokenFromFile(path string) ([sha256.Size]byte, error) {
	if path == "" || strings.ContainsRune(path, '\x00') || !filepath.IsAbs(path) {
		return [sha256.Size]byte{}, errors.New("invalid token_file: want an absolute path")
	}
	// O_NONBLOCK ensures a misconfigured FIFO cannot hang daemon startup before
	// Stat rejects non-regular files.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("token_file: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("token_file %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return [sha256.Size]byte{}, fmt.Errorf("token_file %q: not a regular file", path)
	}
	if info.Size() > maxTokenFileBytes {
		return [sha256.Size]byte{}, fmt.Errorf("token_file %q: exceeds %d bytes", path, maxTokenFileBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxTokenFileBytes+1))
	defer clear(data)
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("token_file %q: %w", path, err)
	}
	if len(data) > maxTokenFileBytes {
		return [sha256.Size]byte{}, fmt.Errorf("token_file %q: exceeds %d bytes", path, maxTokenFileBytes)
	}
	trimmed := bytes.TrimRight(data, "\r\n")
	if err := validateTokenBytes(trimmed); err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("token_file %q: %w", path, err)
	}
	return sha256.Sum256(trimmed), nil
}

func validateTokenBytes(b []byte) error {
	if len(bytes.TrimSpace(b)) == 0 {
		return errors.New("token is empty")
	}
	for i := 0; i < len(b); {
		r, size := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && size == 1 {
			return errors.New("token must be valid UTF-8")
		}
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return errors.New("token must not contain whitespace or control characters")
		}
		i += size
	}
	return nil
}

func isValidPrincipalName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlnum := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 && !isAlnum {
			return false
		}
		if !isAlnum && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}

func isValidEnvName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return false
		}
		if !isAlpha && !isDigit {
			return false
		}
	}
	return true
}
