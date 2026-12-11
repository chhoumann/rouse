package daemon

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/transition"
)

// kind is one pollable source: how to name its subject, how to poll it, and
// its policy defaults.
type kind struct {
	// subject validates ref and returns the subject key, such as "github.pr:acme/app#7".
	subject func(spec api.WatchSpec) (string, error)
	poll    func(ctx context.Context, d *Daemon, cache *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error)
	noisy   []string
	// terminal is the auto_complete condition --once-done applies.
	terminal transition.Match
}

var kinds = map[string]kind{
	"github.pr": {
		subject: githubSubject("github.pr"),
		poll: func(ctx context.Context, d *Daemon, c *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error) {
			ref, _ := source.ParseRef(spec.Ref)
			return d.github.PR(ctx, c, ref)
		},
		// Per-check changes and comments are chatter; checks_state, reviews,
		// head_sha, mergeable_state and state are what an agent acts on.
		noisy:    []string{"checks", "comments"},
		terminal: transition.Match{"state": {In: []string{"merged", "closed"}}},
	},
	"github.issue": {
		subject: githubSubject("github.issue"),
		poll: func(ctx context.Context, d *Daemon, c *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error) {
			ref, _ := source.ParseRef(spec.Ref)
			return d.github.Issue(ctx, c, ref)
		},
		noisy:    []string{"comments"},
		terminal: transition.Match{"state": {In: []string{"closed"}}},
	},
	"github.run": {
		subject: githubSubject("github.run"),
		poll: func(ctx context.Context, d *Daemon, c *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error) {
			ref, _ := source.ParseRef(spec.Ref)
			return d.github.Run(ctx, c, ref)
		},
		noisy:    []string{},
		terminal: transition.Match{"status": {In: []string{"completed"}}},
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
			return "http.json:" + spec.Ref, nil
		},
		poll: func(ctx context.Context, d *Daemon, c *source.Cache, spec api.WatchSpec) (transition.Observation, bool, error) {
			h := http.Header{}
			for k, v := range spec.Headers {
				h.Set(k, os.ExpandEnv(v))
			}
			return source.PollJSON(ctx, d.fetcher, c, spec.Ref, h, spec.Fields)
		},
		noisy: []string{},
	},
}

func githubSubject(prefix string) func(api.WatchSpec) (string, error) {
	return func(spec api.WatchSpec) (string, error) {
		ref, err := source.ParseRef(spec.Ref)
		if err != nil {
			return "", err
		}
		return prefix + ":" + ref.String(), nil
	}
}

// builtinDefaults sit under every policy. Pollers take a silent baseline on
// their first look; webhook routes wake on the first delivery for a subject,
// since a delivery is itself news. Three noisy wakes between substantive
// changes lets an agent see the first comments of a burst without being
// pinned by a storm.
func builtinDefaults(emitInitial bool, noisy []string) api.PolicySpec {
	three := 3
	return api.PolicySpec{Noisy: noisy, EmitInitial: &emitInitial, MaxNoisyWakes: &three}
}

// watchPolicy layers a watch's policy over config defaults for its kind over
// the kind's built-in defaults.
func (d *Daemon) watchPolicy(spec api.WatchSpec) (transition.Policy, error) {
	k := kinds[spec.Kind]
	p := spec.Policy.Over(d.cfg.Defaults[spec.Kind].Over(builtinDefaults(false, k.noisy)))
	if spec.OnceDone && p.AutoComplete == nil {
		if k.terminal == nil {
			return transition.Policy{}, errors.New("once_done needs policy.auto_complete for " + spec.Kind)
		}
		p.AutoComplete = k.terminal
	}
	return p.Policy()
}
