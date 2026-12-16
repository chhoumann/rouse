package daemon

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/transition"
)

type kind struct {
	subject          func(spec api.WatchSpec) (string, error)
	poll             func(ctx context.Context, d *Daemon, cache *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error)
	noisy, quiet     []string
	onceDoneComplete transition.Match
	// derive, when set, rewrites an observation before it is evaluated. It
	// sees the stored fields, the observation as polled, and the watch policy.
	derive func(prev map[string]any, raw transition.Observation, policy transition.Policy) transition.Observation
}

var kinds = map[string]kind{
	"github.pr": {
		subject:          githubSubject("github.pr", source.ParseRef),
		poll:             githubPoll(source.ParseRef, (*source.GitHub).PR),
		noisy:            []string{"comments"},
		quiet:            []string{"checks"},
		onceDoneComplete: transition.Match{"state": {In: []string{"merged", "closed"}}},
		derive:           derivePR,
	},
	"github.issue": {
		subject:          githubSubject("github.issue", source.ParseRef),
		poll:             githubPoll(source.ParseRef, (*source.GitHub).Issue),
		noisy:            []string{"comments"},
		onceDoneComplete: transition.Match{"state": {In: []string{"closed"}}},
	},
	"github.run": {
		subject:          githubSubject("github.run", source.ParseRef),
		poll:             githubPoll(source.ParseRef, (*source.GitHub).Run),
		noisy:            []string{},
		onceDoneComplete: transition.Match{"status": {In: []string{"completed"}}},
	},
	// A repository never finishes, so once_done needs auto_complete.
	"github.repo": {
		subject: githubSubject("github.repo", source.ParseRepo),
		poll:    githubPoll(source.ParseRepo, (*source.GitHub).Repo),
		noisy:   []string{"comments", "reviews"},
		quiet:   []string{"workflows"},
		derive:  deriveRepo,
	},
	"http.json": {
		subject: func(spec api.WatchSpec) (string, error) {
			u, err := url.Parse(spec.Ref)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return "", errors.New("http.json ref must be an http(s) URL")
			}
			if len(spec.Fields) == 0 {
				return "", errors.New("http.json needs at least one field")
			}
			for name, path := range spec.Fields {
				if name == "" || path == "" {
					return "", errors.New("http.json fields need a name and a path")
				}
				if name == "prev" {
					return "", errors.New(`http.json field name "prev" is reserved`)
				}
			}
			return "http.json:" + redact.URL(spec.Ref), nil
		},
		poll: func(ctx context.Context, d *Daemon, c *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error) {
			h := http.Header{}
			for k, v := range spec.Headers {
				h.Set(k, v)
			}
			return source.PollJSON(ctx, d.fetcher, c, spec.Ref, h, spec.Fields)
		},
		noisy: []string{},
	},
}

func kindNames() string {
	names := slices.Sorted(maps.Keys(kinds))
	return strings.Join(names, ", ")
}

type parseRef func(string) (source.Ref, error)

func githubSubject(prefix string, parse parseRef) func(api.WatchSpec) (string, error) {
	return func(spec api.WatchSpec) (string, error) {
		if len(spec.Fields) > 0 || len(spec.Headers) > 0 {
			return "", errors.New("fields and headers apply only to http.json")
		}
		ref, err := parse(spec.Ref)
		if err != nil {
			return "", err
		}
		return prefix + ":" + ref.String(), nil
	}
}

func githubPoll(parse parseRef, observe func(*source.GitHub, context.Context, *source.Cache, source.Ref) (transition.Observation, bool, error)) func(context.Context, *Daemon, *source.Cache, api.WatchSpec) (transition.Observation, bool, error) {
	return func(ctx context.Context, d *Daemon, c *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error) {
		ref, err := parse(spec.Ref)
		if err != nil {
			return nil, false, err
		}
		return observe(d.github, ctx, c, ref)
	}
}

// derivePR rolls checks_state up from the checks left after the ignore
// filters, so an ignored check never moves it. While GitHub recomputes
// mergeability and reports "unknown", it keeps the last known
// mergeable_state, so the round trip through "unknown" never wakes.
func derivePR(prev map[string]any, raw transition.Observation, policy transition.Policy) transition.Observation {
	out := policy.Filter(raw)
	checks, _ := out["checks"].(map[string]any)
	out["checks_state"] = source.ChecksState(checks)
	if known, ok := prev["mergeable_state"]; ok && out["mergeable_state"] == "unknown" {
		out["mergeable_state"] = known
	}
	return out
}

// recentItems bounds the comments and reviews a repository watch keeps, and
// so the state every wake carries, to the latest exchange an agent reads on
// waking.
const recentItems = 20

// deriveRepo keeps the newest 20 comments and reviews among the ones the
// ignore filters kept and the ones stored before, so ignored activity never
// pushes a kept item out, and an item that falls off GitHub's newest page
// stays until newer kept items replace it. A workflow that reads "unknown"
// keeps its stored state, or stays out until it has one, before ignore filters
// run so workflows and workflows_state always agree.
func deriveRepo(prev map[string]any, raw transition.Observation, policy transition.Policy) transition.Observation {
	stored, _ := prev["workflows"].(map[string]any)
	rawWorkflows, _ := raw["workflows"].(map[string]any)
	workflows := make(map[string]any, len(rawWorkflows))
	for name, state := range rawWorkflows {
		if state == "unknown" {
			state = stored[name]
		}
		if state != nil {
			workflows[name] = state
		}
	}
	merged := maps.Clone(raw)
	merged["workflows"] = workflows
	out := policy.Filter(merged)
	out["comments"] = newest(prev["comments"], out["comments"], raw["comments"], "created_at")
	out["reviews"] = newest(prev["reviews"], out["reviews"], raw["reviews"], "submitted_at")
	kept, _ := out["workflows"].(map[string]any)
	out["workflows_state"] = source.ChecksState(kept)
	return out
}

// newest returns the newest recentItems of the stored items and the kept
// ones, newest first by the timestamp at path. An item the poll read, by
// kind and id, comes from kept or not at all, so an edit shows, even one
// that an ignore filter now drops.
func newest(prev, kept, raw any, path string) []any {
	read := map[string]bool{}
	for _, item := range list(raw) {
		read[itemID(item)] = true
	}
	byID := map[string]any{}
	for _, item := range list(prev) {
		if !read[itemID(item)] {
			byID[itemID(item)] = item
		}
	}
	for _, item := range list(kept) {
		byID[itemID(item)] = item
	}
	out := slices.AppendSeq([]any{}, maps.Values(byID))
	slices.SortFunc(out, func(a, b any) int {
		return cmp.Or(strings.Compare(field(b, path), field(a, path)), strings.Compare(itemID(b), itemID(a)))
	})
	return out[:min(len(out), recentItems)]
}

func list(v any) []any {
	items, _ := v.([]any)
	return items
}

func itemID(item any) string { return field(item, "kind") + ":" + field(item, "id") }

func field(item any, path string) string {
	v, _ := transition.Lookup(item, path)
	return transition.String(v)
}

// A route wakes on a subject's first delivery, since a delivery is news.
// Three noisy wakes show the start of a comment burst without pinning an
// agent to a storm.
func builtinDefaults(emitInitial bool, k kind) api.PolicySpec {
	three := 3
	return api.PolicySpec{Noisy: k.noisy, Quiet: k.quiet, EmitInitial: &emitInitial, MaxNoisyWakes: &three}
}

func (d *Daemon) watchPolicy(spec api.WatchSpec) (transition.Policy, error) {
	k, ok := kinds[spec.Kind]
	if !ok {
		return transition.Policy{}, errors.New("unknown kind " + spec.Kind)
	}
	p := spec.Policy.Over(d.cfg.Defaults[spec.Kind].Over(builtinDefaults(false, k)))
	if spec.OnceDone && p.AutoComplete == nil {
		if k.onceDoneComplete == nil {
			return transition.Policy{}, errors.New("once_done needs policy.auto_complete for " + spec.Kind)
		}
		p.AutoComplete = k.onceDoneComplete
	}
	return p.Policy()
}
