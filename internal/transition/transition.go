// Package transition is rouse's pure transition engine. It compares a fresh
// observation of a subject with the stored snapshot and decides whether the
// change should wake anyone. It does no I/O and reads no clock.
package transition

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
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

type Kind string

const (
	Initial     Kind = "initial"
	Substantive Kind = "substantive"
	Noisy       Kind = "noisy"
)

type Transition struct {
	Kind        Kind           `json:"kind"`
	Changed     []string       `json:"changed,omitempty"`
	Before      map[string]any `json:"before,omitempty"`
	State       map[string]any `json:"state"`
	Fingerprint string         `json:"fingerprint"`
	NoisyWakes  int            `json:"noisy_wakes"`
	Completed   bool           `json:"completed,omitempty"`
	At          time.Time      `json:"at"`
}

type Policy struct {
	// Noisy names fields whose changes are noisy. Fields in neither Noisy nor
	// Quiet are substantive.
	Noisy []string `json:"noisy"`
	// Quiet names fields whose changes never wake on their own. They are
	// stored, and ride along when another field wakes.
	Quiet []string `json:"quiet"`
	// Ignore drops list items and map entries before fingerprinting, so they
	// never count as change.
	Ignore []Filter `json:"ignore"`
	// EmitInitial wakes on the first observation instead of silently taking a baseline.
	EmitInitial bool `json:"emit_initial"`
	// MaxNoisyWakes caps noisy-only wakes between substantive changes.
	MaxNoisyWakes int `json:"max_noisy_wakes"`
	// Cooldown is the minimum gap between noisy wakes.
	Cooldown time.Duration `json:"cooldown"`
	// EmitWhen, when set, must hold for a change to wake.
	EmitWhen Match `json:"emit_when,omitempty"`
	// SuppressWhen, when set and holding, stops a change from waking.
	SuppressWhen Match `json:"suppress_when,omitempty"`
	// AutoComplete, when set and holding, marks the subject completed. The
	// observation that completes the subject always wakes, unless EmitWhen or
	// SuppressWhen gate it: a first one even without EmitInitial, and a later
	// one as substantive even when only noisy or quiet fields changed.
	AutoComplete Match `json:"auto_complete,omitempty"`
}

// Filter drops the items of list field Field, or the entries of map field
// Field, for which Match holds. Match sees a map entry as {"key": k, "value": v}.
type Filter struct {
	Field string `json:"field"`
	Match Match  `json:"match"`
}

func (p Policy) Validate() error {
	if p.MaxNoisyWakes < 0 {
		return fmt.Errorf("max_noisy_wakes must be >= 0, got %d", p.MaxNoisyWakes)
	}
	if p.Cooldown < 0 {
		return fmt.Errorf("cooldown must be >= 0, got %s", p.Cooldown)
	}
	for _, name := range p.Quiet {
		if slices.Contains(p.Noisy, name) {
			return fmt.Errorf("%q cannot be both noisy and quiet", name)
		}
	}
	for i, f := range p.Ignore {
		if f.Field == "" || len(f.Match) == 0 {
			return fmt.Errorf("ignore[%d]: field and match are required", i)
		}
		if err := f.Match.Validate(); err != nil {
			return fmt.Errorf("ignore[%d]: %w", i, err)
		}
	}
	for _, pred := range []struct {
		name string
		m    Match
	}{{"emit_when", p.EmitWhen}, {"suppress_when", p.SuppressWhen}, {"auto_complete", p.AutoComplete}} {
		if err := pred.m.Validate(); err != nil {
			return fmt.Errorf("%s: %w", pred.name, err)
		}
	}
	return nil
}

// Evaluate folds the observation next into prev under policy p. It returns the
// snapshot to store and the transition to deliver, or nil. Evaluating the same
// observation twice returns prev unchanged and no transition. It fails only
// when an observation holds a value that is not JSON.
//
// Predicates (EmitWhen, SuppressWhen, AutoComplete) see the new fields, plus
// the previous fields under "prev".
func Evaluate(prev Snapshot, next Observation, p Policy, now time.Time) (Snapshot, *Transition, error) {
	if prev.Completed {
		return prev, nil, nil
	}
	fields := p.Filter(next)
	fp, err := Fingerprint(fields)
	if err != nil {
		return prev, nil, err
	}
	if fp == prev.Fingerprint {
		return prev, nil, nil
	}

	snap := Snapshot{Fields: fields, Fingerprint: fp, NoisyWakes: prev.NoisyWakes, LastNoisyWake: prev.LastNoisyWake}
	env := predicateEnv(fields, prev.Fields)
	snap.Completed = len(p.AutoComplete) > 0 && p.AutoComplete.Holds(env)

	var kind Kind
	var changed []string
	var wake bool
	if prev.Fingerprint == "" {
		kind, wake = Initial, p.EmitInitial || snap.Completed
	} else {
		if changed, err = changedFields(prev.Fields, fields); err != nil {
			return prev, nil, err
		}
		switch {
		case snap.Completed || slices.ContainsFunc(changed, p.substantive):
			kind, wake = Substantive, true
			snap.NoisyWakes = 0
		case slices.ContainsFunc(changed, p.noisy):
			kind = Noisy
			cooled := p.Cooldown == 0 || prev.LastNoisyWake.IsZero() || now.Sub(prev.LastNoisyWake) >= p.Cooldown
			wake = snap.NoisyWakes < p.MaxNoisyWakes && cooled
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

func (p Policy) noisy(name string) bool { return slices.Contains(p.Noisy, name) }

func (p Policy) substantive(name string) bool {
	return !p.noisy(name) && !slices.Contains(p.Quiet, name)
}

func (p Policy) allows(env map[string]any) bool {
	if len(p.EmitWhen) > 0 && !p.EmitWhen.Holds(env) {
		return false
	}
	return len(p.SuppressWhen) == 0 || !p.SuppressWhen.Holds(env)
}

// Filter returns a copy of next without the items and entries p ignores.
// Filtering twice drops nothing more.
func (p Policy) Filter(next Observation) Observation {
	out := maps.Clone(next)
	for _, f := range p.Ignore {
		switch v := out[f.Field].(type) {
		case []any:
			kept := make([]any, 0, len(v))
			for _, item := range v {
				if !f.Match.Holds(item) {
					kept = append(kept, item)
				}
			}
			out[f.Field] = kept
		case map[string]any:
			kept := make(map[string]any, len(v))
			for k, e := range v {
				if !f.Match.Holds(map[string]any{"key": k, "value": e}) {
					kept[k] = e
				}
			}
			out[f.Field] = kept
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

func changedFields(a, b map[string]any) ([]string, error) {
	var out []string
	for k, av := range a {
		bv, ok := b[k]
		if !ok {
			out = append(out, k)
			continue
		}
		ak, err := valueKey(av)
		if err != nil {
			return nil, err
		}
		bk, err := valueKey(bv)
		if err != nil {
			return nil, err
		}
		if string(ak) != string(bk) {
			out = append(out, k)
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out, nil
}

// Fingerprint is the hex SHA-256 of v's canonical JSON with numbers compared
// by value, so 1, 1.0 and 1e0 fingerprint alike.
func Fingerprint(v any) (string, error) {
	b, err := valueKey(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
