package transition

import (
	"math/rand/v2"
	"reflect"
	"testing"
	"time"
)

// TestEngineProperties drives the engine with random observation sequences and
// checks every step against an independent model of the rules:
//
//   - an observation equal to the stored state (after dropping ignored items)
//     never wakes and never changes the snapshot;
//   - a substantive change wakes and resets the noisy budget;
//   - noisy wakes between substantive changes never exceed the cap;
//   - ignored items never change the fingerprint;
//   - evaluating the same observation twice is a no-op.
func TestEngineProperties(t *testing.T) {
	for seed := range uint64(200) {
		rng := rand.New(rand.NewPCG(seed, 99))
		p := Policy{
			Noisy:         []string{"comments", "n"},
			MaxNoisyWakes: rng.IntN(4),
			Ignore:        []Filter{{Field: "comments", Match: Match{"body": {Regex: "^ack"}}}},
		}
		var snap Snapshot
		var model struct {
			state      map[string]any // last stored fields, ignored items removed
			noisyWakes int
		}
		now := t0
		for i := range 60 {
			now = now.Add(time.Minute)
			obs, kept := randomObservation(rng)

			next, ts := Evaluate(snap, obs, p, now)

			switch {
			case model.state == nil:
				if len(ts) != 0 {
					t.Fatalf("seed %d step %d: baseline woke", seed, i)
				}
			case reflect.DeepEqual(model.state, kept):
				if len(ts) != 0 || !reflect.DeepEqual(next, snap) {
					t.Fatalf("seed %d step %d: unchanged state woke or moved the snapshot", seed, i)
				}
			case model.state["s"] != kept["s"]:
				if len(ts) != 1 || ts[0].Kind != Substantive || next.NoisyWakes != 0 {
					t.Fatalf("seed %d step %d: substantive change gave %+v, noisy_wakes=%d", seed, i, ts, next.NoisyWakes)
				}
				model.noisyWakes = 0
			default:
				wantWake := model.noisyWakes < p.MaxNoisyWakes
				if (len(ts) == 1) != wantWake {
					t.Fatalf("seed %d step %d: noisy change woke=%v, want %v (wakes so far %d, cap %d)",
						seed, i, len(ts) == 1, wantWake, model.noisyWakes, p.MaxNoisyWakes)
				}
				if wantWake {
					model.noisyWakes++
				}
			}
			if model.noisyWakes > p.MaxNoisyWakes || next.NoisyWakes > p.MaxNoisyWakes {
				t.Fatalf("seed %d step %d: noisy wakes %d exceed cap %d", seed, i, next.NoisyWakes, p.MaxNoisyWakes)
			}
			if next.Fingerprint != Fingerprint(kept) {
				t.Fatalf("seed %d step %d: ignored items changed the fingerprint", seed, i)
			}
			if again, ts := Evaluate(next, obs, p, now); len(ts) != 0 || !reflect.DeepEqual(again, next) {
				t.Fatalf("seed %d step %d: re-evaluating the same observation was not a no-op", seed, i)
			}
			model.state = kept
			snap = next
		}
	}
}

// randomObservation returns an observation and the same observation with the
// ignored items removed, built independently of the engine.
func randomObservation(rng *rand.Rand) (Observation, map[string]any) {
	s := []string{"open", "closed"}[rng.IntN(2)]
	n := rng.IntN(3)
	var all, kept []any
	for i := range rng.IntN(4) {
		body := []string{"ack: review triggered", "real comment"}[rng.IntN(2)]
		c := map[string]any{"id": i, "body": body}
		all = append(all, c)
		if body != "ack: review triggered" {
			kept = append(kept, c)
		}
	}
	if all == nil {
		all = []any{}
	}
	if kept == nil {
		kept = []any{}
	}
	return Observation{"s": s, "n": n, "comments": all}, map[string]any{"s": s, "n": n, "comments": kept}
}
