package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// Kind defines the contract for a watch kind. Each kind encapsulates subject
// validation and normalization, reset-key extraction, default policy settings,
// polling (given an ephemeral HTTP cache and durable cursor), and observation
// preparation/derivation around the single policy.Filter pass.
type Kind interface {
	Subject(spec api.WatchSpec) (string, error)
	ResetKey(spec api.WatchSpec) string
	Defaults() api.PolicySpec
	OnceDone() transition.Match
	Poll(ctx context.Context, cache *source.Cache, cursor json.RawMessage, spec api.WatchSpec, policy transition.Policy) (obs transition.Observation, nextCursor json.RawMessage, changed bool, err error)
	Prepare(prev map[string]any, raw transition.Observation) transition.Observation
	Derive(prev map[string]any, filtered transition.Observation) transition.Observation
}

func newKinds(gh *source.GitHub, fetcher *source.Fetcher) map[string]Kind {
	return map[string]Kind{
		"github.pr": githubPRKind{
			baseKind: baseKind{
				noisy:            []string{"comments"},
				quiet:            []string{"checks"},
				onceDoneComplete: transition.Match{"state": {In: []string{"merged", "closed"}}},
			},
			gh: gh,
		},
		"github.issue": githubIssueKind{
			baseKind: baseKind{
				noisy:            []string{"comments"},
				onceDoneComplete: transition.Match{"state": {In: []string{"closed"}}},
			},
			gh: gh,
		},
		"github.run": githubRunKind{
			baseKind: baseKind{
				noisy:            []string{},
				onceDoneComplete: transition.Match{"status": {In: []string{"completed"}}},
			},
			gh: gh,
		},
		// A repository never finishes, so once_done needs auto_complete.
		"github.repo": githubRepoKind{
			baseKind: baseKind{
				noisy: []string{"comments", "reviews"},
				quiet: []string{"workflows"},
			},
			gh: gh,
		},
		"http.json": httpJSONKind{
			baseKind: baseKind{
				noisy: []string{},
			},
			fetcher: fetcher,
			gh:      gh,
		},
	}
}

type baseKind struct {
	noisy, quiet     []string
	onceDoneComplete transition.Match
}

func (b baseKind) ResetKey(spec api.WatchSpec) string { return spec.Ref }

func (b baseKind) Defaults() api.PolicySpec {
	return api.PolicySpec{Noisy: b.noisy, Quiet: b.quiet}
}

func (b baseKind) OnceDone() transition.Match { return b.onceDoneComplete }

func (b baseKind) Prepare(_ map[string]any, raw transition.Observation) transition.Observation {
	return raw
}

func (b baseKind) Derive(_ map[string]any, filtered transition.Observation) transition.Observation {
	return filtered
}

type githubPRKind struct {
	baseKind
	gh *source.GitHub
}

func (k githubPRKind) Subject(spec api.WatchSpec) (string, error) {
	return githubSubject("github.pr", source.ParseRef, spec)
}

func (k githubPRKind) Poll(ctx context.Context, cache *source.Cache, _ json.RawMessage, spec api.WatchSpec, _ transition.Policy) (transition.Observation, json.RawMessage, bool, error) {
	ref, err := source.ParseRef(spec.Ref)
	if err != nil {
		return nil, nil, false, err
	}
	obs, changed, err := k.gh.PR(ctx, cache, ref)
	return obs, nil, changed, err
}

// Derive rolls checks_state up from the checks left after the ignore filters,
// so an ignored check never moves it. While GitHub recomputes mergeability and
// reports "unknown", it keeps the last known mergeable_state, so the round
// trip through "unknown" never wakes.
func (k githubPRKind) Derive(prev map[string]any, filtered transition.Observation) transition.Observation {
	out := maps.Clone(filtered)
	checks, _ := out["checks"].(map[string]any)
	out["checks_state"] = source.ChecksState(checks)
	if known, ok := prev["mergeable_state"]; ok && out["mergeable_state"] == "unknown" {
		out["mergeable_state"] = known
	}
	return out
}

type githubIssueKind struct {
	baseKind
	gh *source.GitHub
}

func (k githubIssueKind) Subject(spec api.WatchSpec) (string, error) {
	return githubSubject("github.issue", source.ParseRef, spec)
}

func (k githubIssueKind) Poll(ctx context.Context, cache *source.Cache, _ json.RawMessage, spec api.WatchSpec, _ transition.Policy) (transition.Observation, json.RawMessage, bool, error) {
	ref, err := source.ParseRef(spec.Ref)
	if err != nil {
		return nil, nil, false, err
	}
	obs, changed, err := k.gh.Issue(ctx, cache, ref)
	return obs, nil, changed, err
}

type githubRunKind struct {
	baseKind
	gh *source.GitHub
}

func (k githubRunKind) Subject(spec api.WatchSpec) (string, error) {
	return githubSubject("github.run", source.ParseRef, spec)
}

func (k githubRunKind) Poll(ctx context.Context, cache *source.Cache, _ json.RawMessage, spec api.WatchSpec, _ transition.Policy) (transition.Observation, json.RawMessage, bool, error) {
	ref, err := source.ParseRef(spec.Ref)
	if err != nil {
		return nil, nil, false, err
	}
	obs, changed, err := k.gh.Run(ctx, cache, ref)
	return obs, nil, changed, err
}

type githubRepoKind struct {
	baseKind
	gh *source.GitHub
}

func (k githubRepoKind) Subject(spec api.WatchSpec) (string, error) {
	return githubSubject("github.repo", source.ParseRepo, spec)
}

func (k githubRepoKind) Poll(ctx context.Context, cache *source.Cache, cursor json.RawMessage, spec api.WatchSpec, policy transition.Policy) (transition.Observation, json.RawMessage, bool, error) {
	ref, err := source.ParseRepo(spec.Ref)
	if err != nil {
		return nil, nil, false, err
	}
	var cur source.RepoCursor
	if len(cursor) > 0 {
		if err := json.Unmarshal(cursor, &cur); err != nil {
			return nil, nil, false, err
		}
	}
	keeps := func(comments []any) bool {
		kept := policy.Filter(transition.Observation{"comments": comments})
		return len(list(kept["comments"])) > 0
	}
	obs, next, changed, err := k.gh.Repo(ctx, cache, cur, ref, keeps)
	if err != nil || !changed {
		return obs, nil, changed, err
	}
	nextRaw, err := json.Marshal(next)
	if err != nil {
		return nil, nil, false, err
	}
	return obs, nextRaw, true, nil
}

// Prepare resolves "unknown" workflow states against stored values and unions
// stored comments/reviews with the newly polled ones (letting polled items
// replace stored ones of the same ID) so the single policy.Filter pass applies
// cleanly to both resolved workflows and carried-over items. A reread comment
// only replaces a stored one: without a stored copy it is old, not new.
func (k githubRepoKind) Prepare(prev map[string]any, raw transition.Observation) transition.Observation {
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
	out := maps.Clone(raw)
	out["workflows"] = workflows
	stale := map[string]bool{}
	for _, c := range list(prev["comments"]) {
		stale[itemID(c)] = true
	}
	reread := slices.DeleteFunc(slices.Clone(list(raw["reread"])), func(c any) bool { return !stale[itemID(c)] })
	delete(out, "reread")
	out["comments"] = mergeItems(mergeItems(prev["comments"], reread), raw["comments"])
	out["reviews"] = mergeItems(prev["reviews"], raw["reviews"])
	return out
}

// Derive orders the comments and reviews left after the ignore filters and
// rolls workflows_state up from the workflows left.
func (k githubRepoKind) Derive(prev map[string]any, filtered transition.Observation) transition.Observation {
	out := maps.Clone(filtered)
	open := func(number string) bool {
		for _, name := range []string{"issues", "prs"} {
			if items, _ := filtered[name].(map[string]any); items["#"+number] != nil {
				return true
			}
		}
		return false
	}
	out["comments"] = newestFirst(retireClosed(prev["comments"], filtered["comments"], "number", open), "created_at")
	out["reviews"] = newestFirst(retireClosed(prev["reviews"], filtered["reviews"], "pr", open), "submitted_at")
	kept, _ := out["workflows"].(map[string]any)
	out["workflows_state"] = source.ChecksState(kept)
	return out
}

// retireClosed keeps a watch's state from growing for good. Once an item is
// new, the ones already stored go if their issue or pull request, numbered at
// path, is no longer open. A new item always stays, and without one nothing
// goes, so retiring items never makes a change of its own.
func retireClosed(prev, items any, path string, open func(number string) bool) []any {
	stored := map[string]bool{}
	for _, item := range list(prev) {
		stored[itemID(item)] = true
	}
	isNew := func(item any) bool { return !stored[itemID(item)] }
	if !slices.ContainsFunc(list(items), isNew) {
		return list(items)
	}
	return slices.DeleteFunc(slices.Clone(list(items)), func(item any) bool { return !isNew(item) && !open(field(item, path)) })
}

type httpJSONKind struct {
	baseKind
	fetcher *source.Fetcher
	gh      *source.GitHub
}

func (k httpJSONKind) Subject(spec api.WatchSpec) (string, error) {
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
	for name := range spec.Headers {
		if !target.ValidHeaderName(name) { // It may hold a credential, so do not quote it.
			return "", errors.New("http.json headers: a name holds characters that HTTP does not allow there")
		}
	}
	return "http.json:" + redact.Endpoint(spec.Ref), nil
}

func (k httpJSONKind) Poll(ctx context.Context, cache *source.Cache, _ json.RawMessage, spec api.WatchSpec, _ transition.Policy) (transition.Observation, json.RawMessage, bool, error) {
	h := http.Header{}
	for name, v := range spec.Headers {
		h.Set(name, v)
	}
	if k.gh != nil && k.gh.SharesQuota(ctx, spec.Ref, h) {
		obs, changed, err := k.gh.PollJSON(ctx, cache, spec.Ref, h, spec.Fields)
		return obs, nil, changed, err
	}
	obs, changed, err := source.PollJSON(ctx, k.fetcher, cache, spec.Ref, h, spec.Fields)
	return obs, nil, changed, err
}

// evaluateWatch runs the unified filter -> derive -> compare pipeline for a
// watch observation, executing policy.Filter exactly once.
func evaluateWatch(k Kind, prev transition.Snapshot, raw transition.Observation, policy transition.Policy, now time.Time) (transition.Snapshot, *transition.Transition, error) {
	prepared := k.Prepare(prev.Fields, raw)
	filtered := policy.Filter(prepared)
	derived := k.Derive(prev.Fields, filtered)
	return transition.Compare(prev, derived, policy, now)
}

type parseRef func(string) (source.Ref, error)

func githubSubject(prefix string, parse parseRef, spec api.WatchSpec) (string, error) {
	if len(spec.Fields) > 0 || len(spec.Headers) > 0 {
		return "", errors.New("fields and headers apply only to http.json")
	}
	ref, err := parse(spec.Ref)
	if err != nil {
		return "", err
	}
	return prefix + ":" + ref.String(), nil
}

// mergeItems unions stored and polled items by kind and id, letting any item
// present in raw replace its stored copy (so edits, including ones that an
// ignore filter now drops, take effect).
func mergeItems(prev, raw any) []any {
	byID := map[string]any{}
	for _, item := range list(prev) {
		byID[itemID(item)] = item
	}
	for _, item := range list(raw) {
		byID[itemID(item)] = item
	}
	return slices.AppendSeq(make([]any, 0, len(byID)), maps.Values(byID))
}

// newestFirst sorts items by the timestamp at path (tie-broken by itemID).
func newestFirst(items []any, path string) []any {
	out := append([]any{}, items...)
	slices.SortFunc(out, func(a, b any) int {
		if c := strings.Compare(field(b, path), field(a, path)); c != 0 {
			return c
		}
		return strings.Compare(itemID(b), itemID(a))
	})
	return out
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

func (d *Daemon) kindNames() string {
	names := slices.Sorted(maps.Keys(d.kinds))
	return strings.Join(names, ", ")
}

func (d *Daemon) watchPolicy(spec api.WatchSpec) (transition.Policy, error) {
	k, ok := d.kinds[spec.Kind]
	if !ok {
		return transition.Policy{}, errors.New("unknown kind " + spec.Kind)
	}
	base := k.Defaults()
	if spec.OnceDone {
		if k.OnceDone() != nil {
			base.AutoComplete = k.OnceDone()
		} else if d.cfg.Defaults[spec.Kind].AutoComplete == nil && spec.Policy.AutoComplete == nil {
			return transition.Policy{}, errors.New("once_done needs policy.auto_complete for " + spec.Kind)
		}
	}
	return api.Resolve(base, d.cfg.Defaults[spec.Kind], spec.Policy)
}
