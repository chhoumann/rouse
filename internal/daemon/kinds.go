package daemon

import (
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
	// sees what the ignore filters kept, and the stored fields.
	derive func(prev map[string]any, obs transition.Observation) transition.Observation
}

var kinds = map[string]kind{
	"github.pr": {
		subject:          githubSubject("github.pr"),
		poll:             githubPoll((*source.GitHub).PR),
		noisy:            []string{"comments"},
		quiet:            []string{"checks"},
		onceDoneComplete: transition.Match{"state": {In: []string{"merged", "closed"}}},
		derive:           derivePR,
	},
	"github.issue": {
		subject:          githubSubject("github.issue"),
		poll:             githubPoll((*source.GitHub).Issue),
		noisy:            []string{"comments"},
		onceDoneComplete: transition.Match{"state": {In: []string{"closed"}}},
	},
	"github.run": {
		subject:          githubSubject("github.run"),
		poll:             githubPoll((*source.GitHub).Run),
		noisy:            []string{},
		onceDoneComplete: transition.Match{"status": {In: []string{"completed"}}},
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

func githubSubject(prefix string) func(api.WatchSpec) (string, error) {
	return func(spec api.WatchSpec) (string, error) {
		if len(spec.Fields) > 0 || len(spec.Headers) > 0 {
			return "", errors.New("fields and headers apply only to http.json")
		}
		ref, err := source.ParseRef(spec.Ref)
		if err != nil {
			return "", err
		}
		return prefix + ":" + ref.String(), nil
	}
}

func githubPoll(observe func(*source.GitHub, context.Context, *source.Cache, source.Ref) (transition.Observation, bool, error)) func(context.Context, *Daemon, *source.Cache, api.WatchSpec) (transition.Observation, bool, error) {
	return func(ctx context.Context, d *Daemon, c *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error) {
		ref, err := source.ParseRef(spec.Ref)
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
func derivePR(prev map[string]any, obs transition.Observation) transition.Observation {
	out := maps.Clone(obs)
	checks, _ := obs["checks"].(map[string]any)
	out["checks_state"] = source.ChecksState(checks)
	if known, ok := prev["mergeable_state"]; ok && obs["mergeable_state"] == "unknown" {
		out["mergeable_state"] = known
	}
	return out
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
