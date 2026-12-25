// Package transition is rouse's pure transition engine. It compares a fresh
// observation of a subject with the stored snapshot and decides whether the
// change should wake anyone. It does no I/O and reads no clock.
package transition

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"
)

// Observation is one look at a subject: named fields holding JSON values.
type Observation map[string]any

// Snapshot is everything the engine remembers about a subject between
// evaluations. The zero Snapshot means no baseline yet.
type Snapshot struct {
	Fields        map[string]any `json:"fields,omitempty"`
	Fingerprint   string         `json:"fingerprint,omitempty"`
	NoisyWakes    int            `json:"noisy_wakes"`
	LastNoisyWake time.Time      `json:"last_noisy_wake,omitzero"`
	Completed     bool           `json:"completed,omitempty"`
}

// Same reports whether s and prev hold one evaluated state, by fingerprint.
func (s Snapshot) Same(prev Snapshot) bool {
	return s.Fingerprint != "" && s.Fingerprint == prev.Fingerprint && s.NoisyWakes == prev.NoisyWakes &&
		s.LastNoisyWake.Equal(prev.LastNoisyWake) && s.Completed == prev.Completed
}

type Kind string

const (
	Initial     Kind = "initial"
	Substantive Kind = "substantive"
	Noisy       Kind = "noisy"
	Error       Kind = "error"
	Expired     Kind = "expired"
)

type Transition struct {
	Kind        Kind           `json:"kind"`
	Changed     []string       `json:"changed,omitempty"`
	Before      map[string]any `json:"before,omitempty"`
	State       map[string]any `json:"state"`
	Error       string         `json:"error,omitempty"`
	Fingerprint string         `json:"fingerprint,omitempty"`
	NoisyWakes  int            `json:"noisy_wakes"`
	Completed   bool           `json:"completed,omitempty"`
	At          time.Time      `json:"at"`
}

// PolicyConfig describes a transition policy before compilation. Pass it to
// Compile to validate it and compile all regular expressions eagerly.
type PolicyConfig struct {
	// Noisy names fields whose changes are noisy. Fields in neither Noisy nor
	// Quiet are substantive.
	Noisy []string
	// Quiet names fields whose changes never wake on their own. They are
	// stored, and ride along when another field wakes.
	Quiet []string
	// Ignore drops list items and map entries before fingerprinting, so they
	// never count as change.
	Ignore []Filter
	// EmitInitial wakes on the first observation instead of silently taking a baseline.
	EmitInitial bool
	// MaxNoisyWakes caps noisy-only wakes between substantive changes. Nil means
	// no cap, and 0 that a noisy change never wakes.
	MaxNoisyWakes *int
	// Cooldown is the minimum gap between noisy wakes.
	Cooldown time.Duration
	// EmitWhen, when set, must hold for a change to wake.
	EmitWhen Match
	// SuppressWhen, when set and holding, stops a change from waking.
	SuppressWhen Match
	// AutoComplete, when set and holding, marks the subject completed. The
	// observation that completes the subject always wakes, unless EmitWhen or
	// SuppressWhen gate it: a first one even without EmitInitial, and a later
	// one as substantive even when only noisy or quiet fields changed.
	AutoComplete Match
}

// Policy is a validated, compiled transition policy. Construct one with
// Compile; Evaluate rejects an uncompiled zero-value Policy.
type Policy struct {
	compiled      bool
	noisy         []string
	quiet         []string
	ignore        []compiledFilter
	emitInitial   bool
	maxNoisyWakes int // math.MaxInt without a cap
	cooldown      time.Duration
	emitWhen      Matcher
	suppressWhen  Matcher
	autoComplete  Matcher
}

// Filter drops the items of list field Field, or the entries of map field
// Field, for which Match holds. Match sees a map entry as {"key": k, "value": v}.
type Filter struct {
	Field string `json:"field"`
	Match Match  `json:"match"`
}

type compiledFilter struct {
	field string
	match Matcher
}

// Compile validates cfg and compiles all regular expressions eagerly.
func Compile(cfg PolicyConfig) (Policy, error) {
	maxNoisyWakes := math.MaxInt
	if cfg.MaxNoisyWakes != nil {
		if maxNoisyWakes = *cfg.MaxNoisyWakes; maxNoisyWakes < 0 {
			return Policy{}, fmt.Errorf("max_noisy_wakes must be >= 0, got %d", maxNoisyWakes)
		}
	}
	if cfg.Cooldown < 0 {
		return Policy{}, fmt.Errorf("cooldown must be >= 0, got %s", cfg.Cooldown)
	}
	for _, name := range cfg.Quiet {
		if slices.Contains(cfg.Noisy, name) {
			return Policy{}, fmt.Errorf("%q cannot be both noisy and quiet", name)
		}
	}
	ignore := make([]compiledFilter, 0, len(cfg.Ignore))
	for i, f := range cfg.Ignore {
		if f.Field == "" || len(f.Match) == 0 {
			return Policy{}, fmt.Errorf("ignore[%d]: field and match are required", i)
		}
		m, err := f.Match.Compile()
		if err != nil {
			return Policy{}, fmt.Errorf("ignore[%d]: %w", i, err)
		}
		ignore = append(ignore, compiledFilter{field: f.Field, match: m})
	}
	emitWhen, err := cfg.EmitWhen.Compile()
	if err != nil {
		return Policy{}, fmt.Errorf("emit_when: %w", err)
	}
	suppressWhen, err := cfg.SuppressWhen.Compile()
	if err != nil {
		return Policy{}, fmt.Errorf("suppress_when: %w", err)
	}
	autoComplete, err := cfg.AutoComplete.Compile()
	if err != nil {
		return Policy{}, fmt.Errorf("auto_complete: %w", err)
	}
	return Policy{
		compiled:      true,
		noisy:         slices.Clone(cfg.Noisy),
		quiet:         slices.Clone(cfg.Quiet),
		ignore:        ignore,
		emitInitial:   cfg.EmitInitial,
		maxNoisyWakes: maxNoisyWakes,
		cooldown:      cfg.Cooldown,
		emitWhen:      emitWhen,
		suppressWhen:  suppressWhen,
		autoComplete:  autoComplete,
	}, nil
}

// Evaluate folds the observation next into prev under compiled policy p. It
// returns the snapshot to store and the transition to deliver, or nil.
// Evaluating the same observation twice returns prev unchanged and no
// transition. It fails only when p was not produced by Compile or when an
// observation holds a value that is not JSON.
//
// Predicates (EmitWhen, SuppressWhen, AutoComplete) see the new fields, plus
// the previous fields under "prev".
func Evaluate(prev Snapshot, next Observation, p Policy, now time.Time) (Snapshot, *Transition, error) {
	return Compare(prev, p.Filter(next), p, now)
}

// Compare folds an already-filtered observation into prev under compiled
// policy p, without running p.Filter again. Callers that filter before
// deriving fields (such as check rollups) use Compare to run a single
// filter -> derive -> compare pipeline.
func Compare(prev Snapshot, fields Observation, p Policy, now time.Time) (Snapshot, *Transition, error) {
	if !p.compiled {
		return prev, nil, errors.New("policy must be compiled with Compile")
	}
	if prev.Completed {
		return prev, nil, nil
	}
	fp, err := Fingerprint(fields)
	if err != nil {
		return prev, nil, err
	}
	if fp == prev.Fingerprint {
		return prev, nil, nil
	}

	snap := Snapshot{Fields: fields, Fingerprint: fp, NoisyWakes: prev.NoisyWakes, LastNoisyWake: prev.LastNoisyWake}
	env := predicateEnv(fields, prev.Fields)
	snap.Completed = !p.autoComplete.Empty() && p.autoComplete.Holds(env)

	var kind Kind
	var changed []string
	var wake bool
	if prev.Fingerprint == "" {
		kind, wake = Initial, p.emitInitial || snap.Completed
	} else {
		changed = changedFields(prev.Fields, fields)
		switch {
		case snap.Completed || slices.ContainsFunc(changed, p.substantive):
			kind, wake = Substantive, true
			snap.NoisyWakes = 0
		case slices.ContainsFunc(changed, p.noisyField):
			kind = Noisy
			cooled := p.cooldown == 0 || prev.LastNoisyWake.IsZero() || now.Sub(prev.LastNoisyWake) >= p.cooldown
			wake = snap.NoisyWakes < p.maxNoisyWakes && cooled
		}
	}
	if !wake || !p.allows(env) {
		return snap, nil, nil
	}
	if kind == Noisy {
		snap.NoisyWakes++
		snap.LastNoisyWake = now
	}

	t := &Transition{
		Kind:        kind,
		Changed:     changed,
		State:       fields,
		Fingerprint: fp,
		NoisyWakes:  snap.NoisyWakes,
		Completed:   snap.Completed,
		At:          now,
	}
	if len(changed) > 0 {
		t.Before = make(map[string]any, len(changed))
		for _, name := range changed {
			if v, ok := prev.Fields[name]; ok {
				t.Before[name] = v
			}
		}
	}
	return snap, t, nil
}

func (p Policy) noisyField(name string) bool { return slices.Contains(p.noisy, name) }

func (p Policy) substantive(name string) bool {
	return !p.noisyField(name) && !slices.Contains(p.quiet, name)
}

func (p Policy) allows(env map[string]any) bool {
	return p.emitWhen.Holds(env) && (p.suppressWhen.Empty() || !p.suppressWhen.Holds(env))
}

// Filter returns a copy of next without the items and entries p ignores.
// Filtering twice drops nothing more.
func (p Policy) Filter(next Observation) Observation {
	out := maps.Clone(next)
	for _, f := range p.ignore {
		switch v := out[f.field].(type) {
		case []any:
			kept := make([]any, 0, len(v))
			for _, item := range v {
				if !f.match.Holds(item) {
					kept = append(kept, item)
				}
			}
			out[f.field] = kept
		case map[string]any:
			kept := make(map[string]any, len(v))
			entry := make(map[string]any, 2)
			for k, e := range v {
				entry["key"], entry["value"] = k, e
				if !f.match.Holds(entry) {
					kept[k] = e
				}
			}
			out[f.field] = kept
		}
	}
	return out
}

func predicateEnv(fields, prev map[string]any) map[string]any {
	env := make(map[string]any, len(fields)+1)
	for k, v := range fields {
		env[k] = v
	}
	env["prev"] = prev
	return env
}

func changedFields(a, b map[string]any) []string {
	var out []string
	for k, av := range a {
		if bv, ok := b[k]; !ok || !sameValue(av, bv) {
			out = append(out, k)
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// keyBuffers recycles the canonical JSON Fingerprint only hashes.
var keyBuffers = sync.Pool{New: func() any { return new([]byte) }}

// Fingerprint is the hex SHA-256 of v's canonical JSON with numbers compared
// by value, so 1, 1.0 and 1e0 fingerprint alike.
func Fingerprint(v any) (string, error) {
	buf := keyBuffers.Get().(*[]byte)
	defer keyBuffers.Put(buf)
	b, err := appendKey((*buf)[:0], v)
	if err != nil {
		return "", err
	}
	*buf = b
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
