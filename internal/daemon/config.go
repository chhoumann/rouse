package daemon

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/target"
)

type Config struct {
	// Listen is an optional TCP address for webhooks, and for the API when
	// api_tokens or the legacy token env var is configured.
	Listen     string `json:"listen"`
	UnixSocket string `json:"unix_socket"`
	DB         string `json:"db"`
	// APITokenEnv names the env var holding the legacy single bearer token for
	// the API over HTTP. Default ROUSE_TOKEN.
	APITokenEnv string `json:"api_token_env"`
	// APITokens configures named, individually revocable bearer tokens for the
	// API over HTTP. May be combined with APITokenEnv during migration.
	APITokens    []APITokenConfig `json:"api_tokens"`
	GitHubAPIURL string           `json:"github_api_url"`
	// DedupeTTL is how long webhook delivery IDs are remembered. Omitted means
	// for good, so that no replay is ever taken for news.
	DedupeTTL string `json:"dedupe_ttl"`
	// Retention is how long delivered/dead outbox rows, unreferenced events,
	// retired API watches, and idle snapshots are kept. Omitted, "0", "0s" and
	// "off" keep them for good.
	Retention string `json:"retention"`
	// MaxDBBytes is how much of the database may be in use before the oldest
	// events and their delivered and dead wakes go, whatever Retention says.
	MaxDBBytes *int64 `json:"max_db_bytes"`
	// PruneInterval is how often the three above are applied. Default 1h, or the
	// shortest of the first two if that is shorter.
	PruneInterval string `json:"prune_interval"`
	// OutageAfter is when a watch's transient poll failures wake its target, once
	// per outage. Default 5 failures in a row. A watch may set its own.
	OutageAfter *api.OutageAfter `json:"outage_after"`
	// PollBackoffMax is the longest wait between polls during an outage, unless a
	// watch's interval is longer. Default 1h. A watch may set its own.
	PollBackoffMax string `json:"poll_backoff_max"`
	// MaxBodyBytes bounds a polled response, an API request's body, and the
	// webhook deliveries of a route without a limit of its own. Omitted means no
	// limit.
	MaxBodyBytes *int64 `json:"max_body_bytes"`
	// HookReadTimeout is how long a webhook delivery may take to arrive. Default
	// 10s.
	HookReadTimeout string `json:"hook_read_timeout"`
	// ShutdownTimeout is how long a shutdown waits for requests under way before
	// it cuts them off. Omitted leaves that to whoever stops the daemon.
	ShutdownTimeout string `json:"shutdown_timeout"`
	// Defaults layer under every watch's policy, by kind.
	Defaults       map[string]api.PolicySpec `json:"defaults"`
	Targets        map[string]target.Config  `json:"targets"`
	InlineWebhooks InlineWebhooksConfig      `json:"inline_webhooks"`
	Routes         []RouteConfig             `json:"routes"`
	Watches        []api.WatchSpec           `json:"watches"`
}

// APITokenConfig declares one named API client principal and its token source.
// Exactly one of TokenEnv or TokenFile must be set.
type APITokenConfig struct {
	Name      string `json:"name"`
	TokenEnv  string `json:"token_env,omitempty"`
	TokenFile string `json:"token_file,omitempty"`
	Revoked   bool   `json:"revoked,omitempty"`
}

// InlineWebhooksConfig controls whether API watches without a named webhook
// target may post unauthenticated callbacks to inline URLs. When
// AllowedURLPrefixes is empty (the default), standalone inline webhooks over
// the API are rejected.
type InlineWebhooksConfig struct {
	AllowedURLPrefixes []string `json:"allowed_url_prefixes"`
	// The delivery policy of every inline webhook, as on a target.
	target.DeliveryConfig
}

// RouteConfig is a webhook route served at POST /hooks/{name}.
type RouteConfig struct {
	Name string `json:"name"`
	source.RouteSpec
	Policy  api.PolicySpec    `json:"policy"`
	Targets []string          `json:"targets"`
	Args    map[string]string `json:"args"`
	// Fold turns a delivery for a subject some watch polls into an immediate
	// poll of that watch, instead of a separate observation. If no such watch
	// can poll, or none does before it goes, the delivery is observed as usual.
	Fold bool `json:"fold"`
}

// LoadConfig reads a YAML (or JSON) config. Unknown keys are errors.
func LoadConfig(path string) (Config, error) {
	var cfg Config
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	var doc any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	if doc == nil {
		return cfg, nil
	}
	if m, ok := doc.(map[string]any); ok {
		if v, ok := m["retention"].(int); ok && v == 0 {
			m["retention"] = "0"
		}
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// Home is $ROUSE_HOME, default ~/.rouse: the default place for the database,
// socket and config.
func Home() string {
	if h := os.Getenv("ROUSE_HOME"); h != "" {
		return h
	}
	dir, err := os.UserHomeDir()
	if err != nil {
		return ".rouse"
	}
	return filepath.Join(dir, ".rouse")
}

func expandHome(path string) string {
	rest, ok := strings.CutPrefix(path, "~/")
	if !ok {
		return path
	}
	dir, err := os.UserHomeDir()
	if err != nil {
		return path
	}
	return filepath.Join(dir, rest)
}

// DefaultSocket is $ROUSE_SOCKET, default $ROUSE_HOME/rouse.sock.
func DefaultSocket() string {
	if s := os.Getenv("ROUSE_SOCKET"); s != "" {
		return s
	}
	return filepath.Join(Home(), "rouse.sock")
}
